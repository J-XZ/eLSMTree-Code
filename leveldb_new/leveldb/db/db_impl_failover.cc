// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/compaction_io_gate.h"
#include "db/compaction_ledger.h"
#include "db/write_rpc_status.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/replica_mem_recovery.h"
#include "db/replica_placement.h"
#include "db/replica_slot_owner.h"
#include "db/table_cache.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "db/write_batch_internal.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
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
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/status.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "thread_safe_printx.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xz_grpc_retry.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <gsl/assert>
#include <gsl/gsl>
#include <limits>
#include <memory>
#include <mutex>
#include <pthread.h>
#include <string>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

namespace {

bool SendFailCtrlrTarget(const FailCtrlrTarget& target) {
  const auto fail = [&](const std::string& reason) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "main FAIL_CTRLR", target.ip, target.port, target.ctrlr, reason);
    return false;
  };
  if (!spdk_env::IsPrivateIPv4(target.ip)) {
    return fail("expected a private experiment address");
  }
  if (target.ctrlr.empty() || target.ctrlr.size() > 64 ||
      target.ctrlr.find_first_not_of(
          "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
          "0123456789_.-") != std::string::npos) {
    return fail("invalid controller name");
  }

  std::string reply;
  spdk_env::StorageControlError error;
  if (!spdk_env::ExchangeStorageControlLine(
          target.ip, target.port, "FAIL_CTRLR " + target.ctrlr + "\n",
          spdk_env::kStorageDrainIoTimeout, &reply, &error)) {
    switch (error) {
      case spdk_env::StorageControlError::kSocket:
        return fail("socket failed");
      case spdk_env::StorageControlError::kConnect:
      case spdk_env::StorageControlError::kEndpoint:
        return fail("connect failed or timed out");
      default:
        return fail("request failed or timed out");
    }
  }
  if (reply != "OK") return fail("unexpected reply: " + reply);
  return true;
}

inline bool CanApplyFailover(bool sequence_initialized, bool frozen,
                             uint64_t current_epoch, uint64_t incoming_epoch) {
  return sequence_initialized && frozen && current_epoch == incoming_epoch;
}

template <typename WriterQueue>
bool HasWriterAttemptInFlight(const WriterQueue& writers) {
  for (const auto& entry : writers) {
    const auto* writer = entry.writer;
    const auto state = writer->attempt_state.load(std::memory_order_seq_cst);
    if (state == WriterAttemptState::kWalInFlight ||
        state == WriterAttemptState::kAbandonedWal ||
        state == WriterAttemptState::kApplying) {
      return true;
    }
  }
  return false;
}

template <typename WriterQueue>
bool RebasePendingWriterSequences(WriterQueue& writers, uint64_t visible,
                                  uint64_t incoming, uint64_t* assigned) {
  if (incoming > kMaxSequenceNumber || visible > kMaxSequenceNumber) {
    return false;
  }
  uint64_t old_next = visible + 1;
  uint64_t new_next = std::max(visible, incoming) + 1;
  for (const auto& entry : writers) {
    const auto* writer = entry.writer;
    if (writer->sequence_reserved) {
      const uint64_t count = writer->sequence_count;
      if (count == 0 || writer->sequence_start < old_next ||
          !CanReserveWriteSequenceRange(writer->sequence_start - 1, count) ||
          !CanReserveWriteSequenceRange(new_next - 1, count)) {
        return false;
      }
      old_next = writer->sequence_start + count;
      new_next += count;
    }
  }
  const uint64_t rebased_through = std::max(new_next - 1, old_next - 1);
  if (rebased_through > kMaxSequenceNumber) return false;

  new_next = std::max(visible, incoming) + 1;
  for (const auto& entry : writers) {
    auto* writer = entry.writer;
    if (writer->sequence_reserved) {
      writer->sequence_start = new_next;
      new_next += writer->sequence_count;
    }
  }
  *assigned = rebased_through;
  return true;
}

struct CopyRecoverScore {
  int index = -1;
  int file_count = 0;
  uint64_t watermark = 0;
};

bool CopyRecoverBetter(const CopyRecoverScore& cand,
                       const CopyRecoverScore& best) {
  if (best.index < 0) return cand.index >= 0;
  if (cand.index < 0) return false;
  if (cand.file_count != best.file_count) {
    return cand.file_count > best.file_count;
  }
  if (cand.watermark != best.watermark) return cand.watermark > best.watermark;
  return cand.index > best.index;
}

int PickPreferredCopyIndex(const std::vector<CopyRecoverScore>& scores) {
  CopyRecoverScore best;
  for (const auto& score : scores) {
    if (CopyRecoverBetter(score, best)) best = score;
  }
  return best.index;
}

int CountRecoverVersionFiles(const RecoverVersionReply& reply) {
  int n = 0;
  for (int i = 0; i < reply.file_meta_data_list_list_size(); ++i) {
    n += reply.file_meta_data_list_list(i).file_meta_data_list_size();
  }
  return n;
}

int CountRecoverVersionLevelFiles(const RecoverVersionReply& reply, int level) {
  if (level < 0 || level >= reply.file_meta_data_list_list_size()) return 0;
  return reply.file_meta_data_list_list(level).file_meta_data_list_size();
}

}  // namespace

namespace db_impl_detail {

std::string StorageBdevToControllerName(std::string_view bdev_name) {
  const size_t suffix = bdev_name.find_last_not_of("0123456789");
  if (suffix != bdev_name.npos && suffix + 1 < bdev_name.size() &&
      bdev_name[suffix] == 'n') {
    bdev_name.remove_suffix(bdev_name.size() - suffix);
  }
  return std::string(bdev_name);
}

std::vector<FailCtrlrTarget> BuildFailCtrlrTargetsForDeadSlot(
    int dead_slot,
    const std::vector<std::vector<std::string>>&
        storage_node_names_for_each_copy,
    const std::map<std::string, std::string>& storage_node_ip_map, int port) {
  if (dead_slot < 0 || static_cast<size_t>(dead_slot) >=
                           storage_node_names_for_each_copy.size()) {
    return {};
  }

  std::set<std::string> controllers;
  std::set<std::string> dead_ips;
  for (const auto& bdev : storage_node_names_for_each_copy[dead_slot]) {
    controllers.insert(StorageBdevToControllerName(bdev));
    const auto ip = storage_node_ip_map.find(bdev);
    if (ip != storage_node_ip_map.end()) dead_ips.insert(ip->second);
  }

  std::set<std::string> surviving_ips;
  for (size_t slot = 0; slot < storage_node_names_for_each_copy.size();
       ++slot) {
    if (slot == static_cast<size_t>(dead_slot)) continue;
    for (const auto& bdev : storage_node_names_for_each_copy[slot]) {
      const auto ip = storage_node_ip_map.find(bdev);
      if (ip != storage_node_ip_map.end() && !dead_ips.contains(ip->second) &&
          spdk_env::IsPrivateIPv4(ip->second)) {
        surviving_ips.insert(ip->second);
      }
    }
  }

  std::vector<FailCtrlrTarget> targets;
  for (const auto& ip : surviving_ips) {
    for (const auto& ctrlr : controllers) {
      targets.push_back({ip, port, ctrlr});
    }
  }
  return targets;
}

}  // namespace db_impl_detail

void DBImpl::LaunchFailCtrlrForDeadSlot(int dead_slot, uint64_t epoch) {
  std::lock_guard<std::mutex> lock(fail_ctrlr_mu_);
  if (pending_fail_ctrlr_.valid()) pending_fail_ctrlr_.wait();
  fail_ctrlr_epoch_ = epoch;

  const auto& config = my_config::g_xz_config;
  if (dead_slot < 0 || !config.HasStorageTopology()) {
    std::promise<bool> ready;
    pending_fail_ctrlr_ = ready.get_future();
    ready.set_value(true);
    return;
  }

  auto targets = BuildFailCtrlrTargetsForDeadSlot(
      dead_slot, config.GetStorageNodeNamesForEachCopy(),
      config.GetStorageNodeIpMap(), my_config::kCompiledStorageDrainPort);
  pending_fail_ctrlr_ = std::async(
      std::launch::async, [dead_slot, epoch, targets = std::move(targets)] {
        thread_safe_print::FaTs("main_fail_ctrlr_enter",
                                " dead_slot=", dead_slot, " epoch=", epoch,
                                " targets=", targets.size());
        std::vector<std::future<bool>> requests;
        requests.reserve(targets.size());
        for (const auto& target : targets) {
          requests.push_back(
              std::async(std::launch::async, SendFailCtrlrTarget, target));
        }
        bool ok = true;
        for (auto& request : requests) {
          if (!request.get()) ok = false;
        }
        thread_safe_print::FaTs("main_fail_ctrlr_done", " epoch=", epoch,
                                " ok=", ok ? 1 : 0);
        return ok;
      });
}

bool DBImpl::WaitFailCtrlrForEpoch(uint64_t epoch) {
  std::future<bool> pending;
  {
    std::lock_guard<std::mutex> lock(fail_ctrlr_mu_);
    if (!pending_fail_ctrlr_.valid() || fail_ctrlr_epoch_ != epoch) return true;
    pending = std::move(pending_fail_ctrlr_);
  }
  return pending.get();
}

namespace {

template <typename Dispatch>
int RunFailoverFanout(size_t capacity, Dispatch dispatch) {
  std::vector<std::thread> fanout;
  if (capacity != 0) fanout.reserve(capacity);
  dispatch(
      [&](auto call, auto... args) { fanout.emplace_back(call, args...); });
  for (auto& thread : fanout) {
    thread.join();
  }
  return static_cast<int>(fanout.size());
}

template <typename Client, typename Arg, typename Reply, typename StubFn>
bool FailoverSyncCall(Client* client, StubFn stub_fn, const Arg& arg,
                      Reply* reply, std::string* err,
                      std::chrono::seconds budget = std::chrono::seconds(15)) {
  if (client == nullptr) {
    if (err != nullptr) {
      *err = "null client";
    }
    return false;
  }
  const auto call = client->template CallSync<Arg, Reply>(
      stub_fn, arg, {std::chrono::system_clock::now() + budget});
  if (!call->GetStatus()->ok()) {
    if (err != nullptr) {
      *err = call->GetStatus()->error_message();
    }
    return false;
  }
  if (reply != nullptr) {
    call->GetReplyMove(*reply);
  }
  return true;
}

}  // namespace

Status DBImpl::RunMainTakeover() {
  auto* zk = spdk_env_->GetZookeeperClient();
  auto& r = main_authority_;
  const ProcessIdentity old_main{r.main_node_id, r.main_boot_inc};
  const auto old_ip =
      r.main_rpc_endpoint.substr(0, r.main_rpc_endpoint.find(':'));
  const auto self = LocalProcessIdentity();
  auto expected = compute_node_ids_;
  expected.front() = old_main.physical_node_id;
  const auto& live = r.ordered_live_compute_nodes;
  auto binding = spdk_env_->VerifyComputeBinding(
      self.physical_node_id, self.boot_inc, options_.db_rpc_server_ip);
  if (!binding.ok()) return binding;
  if (live.size() < 2 || r.authority_epoch == UINT64_MAX ||
      r.membership_epoch == UINT64_MAX ||
      !std::is_permutation(live.begin(), live.end(), expected.begin(),
                           expected.end()) ||
      self == old_main || self.physical_node_id != compute_node_ids_.front() ||
      std::find(expected.begin() + 1, expected.end(), self.physical_node_id) !=
          expected.end() ||
      r.replica_config_epoch == UINT64_MAX)
    return Status::Aborted("invalid main takeover topology");
  env_posix_->CreateDir(dbname_);
  auto s = env_posix_->LockFile(LockFileName(dbname_), &db_lock_);
  if (!s.ok()) return s;
  r.state = MainAuthorityState::kRecovering;
  ++r.authority_epoch;
  r.main_node_id = self.physical_node_id;
  r.main_boot_inc = self.boot_inc;
  r.main_rpc_endpoint = options_.db_rpc_server_ip + ":" +
                        std::to_string(options_.db_rpc_server_port);
  s = zk->WriteMainAuthorityCas(r, main_authority_version_,
                                &main_authority_version_);
  if (!s.ok()) return s;
  s = OpenSharedIssuer();
  if (!s.ok()) return s;
  authority_->SetMembershipEpoch(r.membership_epoch);
  auto checkpoint = std::make_shared<RoutingCheckpointTracker>();
  s = zk->ReadRoutingCheckpoint(checkpoint.get(), &checkpoint_version_);
  if (!s.ok()) return s;
  PublishRecords records;
  CollectProtectedBlocksReply recovered;
  s = RecoverMainRouting(old_main, *checkpoint, records, recovered);
  if (s.ok()) s = RestoreTakeoverWindows(records, *checkpoint);
  if (!s.ok()) return s;

  s = spdk_env_->DrainDeadComputeFromStorage(
      old_main.physical_node_id, old_main.boot_inc, old_ip,
      spdk_env::BuildComputeHostNqn(old_main.physical_node_id,
                                    old_main.boot_inc));
  if (!s.ok()) return s;

  std::vector<std::pair<uint64_t, ReservationState>> states;
  uint64_t ledger_hi = 0;
  std::vector<RecoveredReservation> jobs;
  s = authority_->RecoverLedger(&states, nullptr, &ledger_hi, &jobs);
  if (!s.ok()) return s;
  {
    MutexLock lock(&mutex_);
    bool save = false;
    s = versions_->Recover(&save, true, SlotRebindGeneration(source_copy_));
    if (!s.ok()) return s;
    versions_->SetSourceTableHarvestInProgress(true);
    last_completed_client_edit_id_ = versions_->DurableEditId();
    owner_sequences_.max_installed_sequence =
        versions_->OwnerMaxInstalledSequences();
    owner_sequences_.inherited_sequence_floor =
        checkpoint->inherited_sequence_floor;
  }
  uint64_t job = shared_job_hi_;
  for (auto [id, state] : states) job = std::max(job, id);
  for (auto [id, attempt] : versions_->InstalledCompactionAttempts())
    job = std::max(job, id);
  const auto floor = ComputeSafeFileNumberFloor(
      versions_->NextFileNumberForAuthority(), shared_file_hi_,
      std::max(shared_file_hi_, versions_->LogNumber()), ledger_hi);
  if (job >= kJobIdLimit - 1 || floor >= UINT64_MAX - 1)
    return Status::IOError("takeover issuer exhausted");
  s = PersistIssuerHighWater(floor + 1, job + 1);
  if (!s.ok()) return s;
  authority_->SetNextJobId(job + 1);
  file_number_issuer_->RaiseToAtLeast(floor + 1);
  s = versions_->ReserveTakeoverManifest(floor);
  if (s.ok()) s = authority_->OpenLedgerForAppend();
  if (!s.ok()) return s;

  ReplicaMemHarvestMerger merger;
  s = HarvestReplicaMem(&merger);
  if (!s.ok()) return s;
  auto executors = std::make_shared<ExecutorPeers>();
  const auto& configured = my_config::g_xz_config.GetReplicaExecutorNodeIds();
  if (configured.empty()) {
    *executors = compute_nodes_;
  } else {
    for (uint32_t id : configured) {
      if (id == old_main.physical_node_id) id = self.physical_node_id;
      const auto peer =
          std::find_if(compute_nodes_.begin(), compute_nodes_.end(),
                       [id](const auto& p) { return p.node_id == id; });
      if (peer == compute_nodes_.end())
        return Status::Corruption("unknown takeover executor");
      executors->push_back(*peer);
    }
  }
  s = RecoverMainSlots(old_main, old_ip, recovered);
  if (!s.ok()) return s;
  const auto slots = slot_owners_;
  if (recovered.copy_watermark() == UINT64_MAX)
    return Status::Corruption("takeover epoch or watermark exhausted");
  s = BuildAndPublishMembership(compute_node_ids_, r.membership_epoch + 1);
  if (!s.ok()) return s;
  const auto join_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(30);
  for (;;) {
    s = RegisterSelfAsMember();
    if (s.ok()) break;
    if (self.physical_node_id != old_main.physical_node_id ||
        !spdk_env::FileRpcStatusIsNodeExists(s.ToString()) ||
        std::chrono::steady_clock::now() >= join_deadline)
      return s;
    std::this_thread::sleep_for(
        std::chrono::milliseconds(config::kJoinBarrierPollMs));
  }
  replica_config_epoch_.store(r.replica_config_epoch + 1);
  replica_topology_history_[r.replica_config_epoch + 1] = {executors, slots};
  const auto survivors = executor_peers_;
  executor_peers_ = executors;
  s = RepairReplicaMem(old_main.physical_node_id, merger);
  if (!s.ok()) return s;
  s = RecoverMainTables(old_main, merger,
                        SnapshotActiveRangeMap()->previous_generation_ceiling);
  if (!s.ok()) return s;
  FileSetAndMeta snapshot;
  {
    MutexLock lock(&mutex_);
    snapshot = versions_->GetAllFilesMeta();
    snapshot.authority_epoch = r.authority_epoch;
    snapshot.copy_latest_edit_id = recovered.copy_watermark();
    snapshot.main_node_id = self.physical_node_id;
    EnsureOrderedOutboxLocked(ordered_outbox_);
    EnsureOrderedOutboxLocked(ordered_outbox_copy_);
    ordered_outbox_->StartNewEpoch(r.authority_epoch, snapshot.latest_edit_id);
    ordered_outbox_copy_->StartNewEpoch(r.authority_epoch,
                                        snapshot.copy_latest_edit_id);
  }
  UnrefPinnedVersion(std::exchange(snapshot.remote_version, {}));
  SlotOwners old;
  for (auto [slot, node] : main_authority_.replica_slot_owners) {
    auto it = recovered.slot_owner_epochs().find(slot);
    if (it == recovered.slot_owner_epochs().end())
      return Status::Corruption("missing replica epoch");
    old.push_back({static_cast<int>(slot), node, it->second});
  }
  ConfirmedComputeFailure failure{old_main.physical_node_id, old_main.boot_inc,
                                  r.authority_epoch, true, true};
  failure.recovery_edit_id = versions_->DurableEditId();
  failure.revoked_leases = authority_->FileNumberLeasesFor(old_main);
  if (!ConfirmComputeFailure(failure))
    return Status::Aborted("conflicting main failure");
  if (main_authority_.has_pending_add_replica) {
    const auto slot =
        static_cast<int>(main_authority_.pending_add_replica_slot);
    const auto owner =
        std::find_if(slot_owners_->begin(), slot_owners_->end(),
                     [slot](const auto& peer) { return peer.slot == slot; });
    if (owner != slot_owners_->end() &&
        owner->owner_node_id == self.physical_node_id &&
        std::none_of(old.begin(), old.end(),
                     [slot](auto peer) { return peer.slot == slot; }))
      old.push_back({slot, old_main.physical_node_id, owner->owner_epoch - 1});
  }
  s = SettleReplicaCopies(failure, old, *slots);
  if (!s.ok()) return s;
  for (const auto& slot : *slots) {
    if (slot.owner_node_id != self.physical_node_id) continue;
    auto local = GetReplicaSlotOwner(slot.slot);
    if (!local) return Status::Corruption("missing local replica");
    local->SetFrozen(true, slot.owner_epoch);
    s = local->Resync(snapshot, source_copy_);
    if (!s.ok()) return s;
  }
  CollectProtectedBlocksArg request;
  request.set_dead_node_id(old_main.physical_node_id);
  request.set_dead_boot_inc(old_main.boot_inc);
  request.set_takeover_epoch(r.authority_epoch);
  *request.mutable_takeover_routing() = SnapshotActiveRangeMap()->ToProto();
  FileSetAndMeta2RecoverVersionReply(snapshot,
                                     request.mutable_takeover_version());
  auto topology = ReplicaTopologyUpdate();
  topology.mutable_live_compute_node_ids()->Assign(compute_node_ids_.begin(),
                                                   compute_node_ids_.end());
  *request.mutable_takeover_topology() = std::move(topology);
  for (const auto& [id, record] : records)
    *request.add_committed_windows() = record;
  for (const auto& peer : *survivors) {
    {
      MutexLock lock(&mutex_);
      const auto handle = PinVersionLocked(versions_->DurableVersion());
      recovery_exported_pins_.emplace(
          handle, ProcessIdentity{peer.node_id, follower_boot_incarnations_.at(
                                                    peer.node_id)});
      RpcObjectHandleToPb(
          handle, request.mutable_takeover_version()->mutable_remote_version());
    }
    request.clear_installed_flushes();
    for (const auto& [key, completion] : versions_->SourceTableCompletions()) {
      if (key.source_node_id == peer.node_id &&
          key.source_boot_inc == follower_boot_incarnations_.at(peer.node_id))
        (*request.mutable_installed_flushes())[key.mem_seq] =
            completion.output_file_number;
    }
    CollectProtectedBlocksReply reply;
    std::string error;
    if (!FailoverSyncCall(peer.client,
                          &XzxzServiceTest::Stub::CollectProtectedBlocks,
                          request, &reply, &error, std::chrono::seconds(120)) ||
        !reply.error().empty() ||
        reply.applied_edit_id() != snapshot.latest_edit_id ||
        reply.copy_watermark() != snapshot.copy_latest_edit_id ||
        reply.survivor_boot() != follower_boot_incarnations_.at(peer.node_id))
      return Status::IOError("settle survivor", error + reply.error());
    if (reply.covered_shard_epoch()) {
      MutexLock lock(&mutex_);
      const auto pin = wal_retention_by_owner_.find(peer.node_id);
      if (pin != wal_retention_by_owner_.end() &&
          pin->second.target_epoch != reply.covered_shard_epoch())
        return Status::Corruption("unexpected takeover coverage epoch");
      MarkHandoffSourceFlushedLocked(peer.node_id, reply.covered_shard_epoch());
      wal_retention_by_owner_.erase(peer.node_id);
    }
  }
  s = ReplicateTakeoverImm();
  if (!s.ok()) return s;
  {
    MutexLock lock(&mutex_);
    InitFollowerPropagationWatermarks(snapshot.latest_edit_id);
    for (const auto& owner : *slots)
      copy_acked_watermark_[owner.slot] = snapshot.copy_latest_edit_id;
  }
  s = FinishMainRecovery(old_main, job + 1, jobs, old);
  if (!s.ok()) return s;
  {
    MutexLock lock(&mutex_);
    checkpoint->inherited_sequence_floor[self.physical_node_id] =
        owner_sequences_.TakeoverFloor(self.physical_node_id, 0);
  }
  s = StoreCheckpoint(std::move(checkpoint));
  if (!s.ok()) return s;

  for (const auto& peer : *executors) {
    if (peer.node_id == self.physical_node_id) continue;
    grpc_to_peer_compute_.push_back(peer.client);
    peer_compute_ids_.push_back(peer.node_id);
  }
  replica_sst_pool_ =
      std::make_unique<threadpool::ThreadPool>(4, nullptr, "replicaSst");
  {
    MutexLock lock(&mutex_);
    InstallSuperVersionLocked(versions_->current());
    s = PublishMainTopology(nullptr, true, true);
  }
  if (!s.ok()) return s;
  main_started_clients_ = true;
  reshard_planner_.settling_takeover.store(true, std::memory_order_release);
  StartComputeWorkers();
  StartSstFilePrecreate();
#ifdef REPLICA_MEM
  StartReplicaSender();
#endif
  {
    MutexLock lock(&mutex_);
    ResumeAfterTakeover();
  }
  register_business_handlers_();
  register_business_handlers_ = {};
  StartBgCheckThread();
  CollectProtectedBlocksArg publish;
  publish.set_dead_node_id(old_main.physical_node_id);
  publish.set_dead_boot_inc(old_main.boot_inc);
  publish.set_takeover_epoch(r.authority_epoch);
  publish.set_publish_ready(true);
  for (const auto& peer : *survivors) {
    CollectProtectedBlocksReply reply;
    std::string error;
    if (!FailoverSyncCall(peer.client,
                          &XzxzServiceTest::Stub::CollectProtectedBlocks,
                          publish, &reply, &error) ||
        !reply.error().empty() ||
        reply.survivor_boot() != follower_boot_incarnations_.at(peer.node_id))
      return Status::IOError("publish ready to survivor",
                             error + reply.error());
  }
  if (!records.empty()) {
    s = SettleTakeoverWindows(records);
    if (!s.ok()) return s;
  }
  {
    std::lock_guard lock(sample_mu_);
    reshard_planner_.Reset();
    reshard_planner_.settling_takeover.store(false, std::memory_order_release);
  }
  round_ready_.notify_one();
  return Status::OK();
}

void DBImpl::ResumeAfterTakeover() {
  mutex_.AssertHeld();
  ready_authority_ = main_authority_;
  wait_main_.waiting.store(false);
  storage_failover_frozen_.store(false);
  for (const auto& context : writer_resources_) {
    if (!context) continue;
    MutexLock admission(&context->admission_mu);
    context->admission_cv.SignalAll();
    context->dispatch_cv.SignalAll();
  }
  writer_attempt_cv_.SignalAll();
  storage_failover_cv_.SignalAll();
  background_work_finished_signal_.SignalAll();
  commit_window_cv_.notify_all();
  WakeSnapshotWatchersLocked();
  NotifyGcFloorReporter();
  ScheduleMainEditApply();
  MaybeScheduleCompaction();
}

Status DBImpl::PlanTakeoverSlots(const MainAuthorityRecord& authority,
                                 uint32_t dead, const std::string& old_ip,
                                 const ExecutorPeers& peers,
                                 const CollectProtectedBlocksReply& recovered,
                                 SlotOwners& slots,
                                 std::optional<AddReplicaArg>& pending) {
  auto owners = authority.replica_slot_owners;
  if (authority.has_pending_add_replica &&
      std::none_of(owners.begin(), owners.end(), [&](auto entry) {
        return entry.first == authority.pending_add_replica_slot;
      })) {
    auto& add = pending.emplace();
    if (!add.ParseFromString(authority.pending_add_replica_target) ||
        add.slot() < 0 || add.slot() != authority.pending_add_replica_slot ||
        add.stage() != authority.pending_add_replica_stage ||
        (add.stage() != 0 && add.stage() != 1))
      return Status::Corruption("invalid pending AddReplica");
    const auto target =
        std::find_if(peers.begin(), peers.end(), [&](const auto& peer) {
          return peer.ip == add.copy_rpc_ip() &&
                 peer.port == add.copy_rpc_port();
        });
    if (target == peers.end() && add.copy_rpc_ip() != old_ip)
      return Status::Aborted("unknown AddReplica target");
    owners.emplace_back(add.slot(),
                        target == peers.end() ? dead : target->node_id);
  }
  std::set<uint32_t> seen;
  for (auto [slot, owner] : owners) {
    if (slot == authority.current_primary_slot || !seen.insert(slot).second)
      return Status::Corruption("invalid takeover replica slot");
    const auto found = recovered.slot_owner_epochs().find(slot);
    const uint64_t epoch =
        found == recovered.slot_owner_epochs().end() ? 0 : found->second;
    if (!epoch && (!pending || pending->slot() != slot))
      return Status::Corruption("missing replica owner epoch");
    const bool replace = owner == dead;
    const auto node = replace ? authority.main_node_id : owner;
    const auto peer =
        std::find_if(peers.begin(), peers.end(),
                     [node](const auto& p) { return p.node_id == node; });
    if (peer == peers.end() || epoch >= (1ULL << 31) - 1)
      return Status::Corruption("invalid takeover slot owner");
    const uint64_t next = replace ? epoch + 1 : std::max<uint64_t>(1, epoch);
    slots.push_back({static_cast<int>(slot), node, next, peer->client});
  }
  return Status::OK();
}

Status DBImpl::RecoverMainSlots(ProcessIdentity old_main,
                                const std::string& old_ip,
                                CollectProtectedBlocksReply& recovered) {
  auto slots = std::make_shared<SlotOwners>();
  std::optional<AddReplicaArg> pending;
  auto status =
      PlanTakeoverSlots(main_authority_, old_main.physical_node_id, old_ip,
                        compute_nodes_, recovered, *slots, pending);
  if (!status.ok()) return status;
  for (const auto& peer : *slots) {
    if (!slot_envs_.contains(peer.slot))
      return Status::Corruption("unknown replica slot");
  }
  if (pending && pending->stage() == 0) {
    if (!NormalizeAddReplicaMembers(&*pending) ||
        !QuiesceForAddReplicaRebind(*pending) ||
        !PrepareFileEnvForAddReplica(*pending) ||
        !RebindAddReplicaLocal(*pending) || !BroadcastAddReplica(*pending))
      return Status::IOError("resume pending replica storage binding");
  }
  try {
    for (auto& [slot, state] : slot_copy_state_) {
      const auto generation = spdk_env_->GetStorageSlotGeneration(slot);
      if (slot == source_copy_ && generation != state.rebind_generation.load())
        return Status::Aborted("takeover primary generation changed");
      state.rebind_generation.store(generation);
    }
  } catch (const std::exception& error) {
    return Status::IOError("takeover storage generation", error.what());
  }
  for (const auto& peer : *slots) {
    spdk_env_->AuthorizeCommittedRetirement(peer.slot, peer.owner_node_id);
    const bool local =
        peer.owner_node_id == LocalProcessIdentity().physical_node_id;
    const bool unpublished = pending && pending->slot() == peer.slot;
    if (!local && !unpublished) continue;
    TakeoverReplicaSlotArg open;
    open.set_slot(peer.slot);
    open.set_new_owner_node_id(peer.owner_node_id);
    open.set_new_owner_epoch(peer.owner_epoch);
    open.set_open_fresh_slot(unpublished);
    TakeoverReplicaSlotReply reply;
    std::string error;
    if (local)
      HandleTakeoverReplicaSlot(open, &reply);
    else if (!FailoverSyncCall(peer.client,
                               &XzxzServiceTest::Stub::TakeoverReplicaSlot,
                               open, &reply, &error))
      return Status::IOError("open replica", error);
    if (!reply.ok() || reply.owner_epoch() != peer.owner_epoch)
      return Status::IOError("open replica", reply.error());
    recovered.set_copy_watermark(
        std::max(recovered.copy_watermark(), reply.recovered_watermark()));
  }
  slot_owners_ = std::move(slots);
  return Status::OK();
}

Status DBImpl::FinishMainRecovery(ProcessIdentity dead, uint64_t next_job_id,
                                  const std::vector<RecoveredReservation>& jobs,
                                  const SlotOwners& old) {
  const auto epoch = main_authority_.authority_epoch;
  const auto self = LocalProcessIdentity();
  const auto primary = versions_->LastInstalledGcMeta();
  auto gc = GetOrCreateGcSlot(primary.pool_incarnation, primary.slot_id);
  if (!gc || primary.slot_id != source_copy_)
    return Status::Corruption("invalid primary GC slot");
  auto attempts = versions_->RecoveredGcAttemptIds();
  auto settled = versions_->InstalledCompactionAttempts();
  for (auto [id, attempt] : settled) {
    attempts.insert(CompactionGcAttemptId(id, attempt));
  }
  auto status = InitializeGcHolder();
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    for (const auto& [node, boot] : follower_boot_incarnations_)
      gc_registered_holder_by_node_[node] =
          VersionBlockGcSlot::ComputeHolderName(node, boot);
  }
  status = gc->RecoverPrimary(
      attempts, BuildExpectedPrimaryGcHolders(),
      spdk_env_->GetDataBlockCount(primary.slot_id),
      [this, primary](uint64_t seq, const std::vector<uint64_t>& blocks,
                      uint32_t batch, bool final_batch) {
        return spdk_env_->ReleaseGcVersionBlocks(primary.slot_id,
                                                 primary.pool_incarnation, seq,
                                                 blocks, batch, final_batch);
      });
  if (!status.ok()) return status;
  for (const auto& job : jobs) {
    if (!ReservationHoldsTokens(job.state)) continue;
    status = reservation_table_->TryReserve(job.req);
    if (!status.ok()) return status;
  }
  for (const auto& job : jobs) {
    const auto& req = job.req;
    settled.emplace(req.job_id, req.attempt);
    if (!ReservationHoldsTokens(job.state)) continue;
    const bool installed = versions_->InstalledCompactionAttempts().contains(
        {req.job_id, req.attempt});
    status = authority_->PersistAndReleaseJob(
        req.job_id, req.attempt, installed, req.shard_id, {}, false, {});
    NotifyProtectionDrain();
    if (!status.ok()) return status;
    if (!installed) {
      status = gc->CleanupUnsealedStaging(
          VersionBlockGcSlot::StagingName(req.job_id, req.attempt));
      if (!status.ok()) return status;
    }
  }
  std::set<int> destinations;
  for (const auto& owner : *slot_owners_) destinations.insert(owner.slot);
  ConfirmedComputeFailure failure{dead.physical_node_id, dead.boot_inc, epoch,
                                  true, true};
  std::set<CompactionAttempt> active_subwork_holds;
  std::map<int, std::shared_ptr<VersionBlockGcSlot>> recovery_slots;
  for (const auto& [slot, env] : slot_envs_) {
    auto pool = spdk_env_->GetPoolIncarnation(slot);
    if (!pool) continue;
    auto owner_gc = GetOrCreateGcSlot(pool, slot);
    if (!owner_gc) return Status::IOError("missing recovery GC slot");
    status = owner_gc->ListSubworkOpHolds(next_job_id, &active_subwork_holds);
    if (!status.ok()) return status;
    recovery_slots.emplace(slot, owner_gc);
  }
  status = OrchestrateSettleSurvivingExecutorOutputs(failure, &jobs,
                                                     active_subwork_holds);
  if (status.ok()) {
    authority_->RevokeLeasesForProcess(dead);
    status = ReclaimDeadComputeUnusedBlocks(dead.physical_node_id,
                                            dead.boot_inc, true);
  }
  if (!status.ok()) return status;
  for (const auto& [slot, owner_gc] : recovery_slots) {
    status = owner_gc->ReleaseTakeoverHolds(epoch - 1, dead.boot_inc,
                                            destinations, settled, next_job_id);
    if (!status.ok()) return status;
    for (const auto& owner : old) {
      if (!owner.owner_epoch || owner.slot != slot ||
          owner.owner_node_id != dead.physical_node_id)
        continue;
      status =
          owner_gc->UnregisterHolder(VersionBlockGcSlot::SlotOwnerHolderName(
              owner.owner_node_id, owner.owner_epoch));
      if (!status.ok()) return status;
    }
  }
  status = UnregisterFailedComputeGcHolder(dead);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    std::set<uint64_t> live;
    VersionSet::AddLiveFilesFromVersion(versions_->current(), &live);
    for (const auto& [key, completion] : versions_->SourceTableCompletions()) {
      for (const auto& [slot, state] : completion.slot_obligations) {
        if (state != SlotAddL0ObligationState::kPending) continue;
        versions_->SettleSourceTableSlot(
            key, slot,
            destinations.contains(slot) &&
                    live.contains(completion.output_file_number)
                ? SlotAddL0ObligationState::kDurable
                : SlotAddL0ObligationState::kSuperseded);
      }
      retry_source_table_retirements_.insert(key);
    }
    versions_->SetSourceTableHarvestInProgress(false);
    RefreshSurvivingCompletionHoldersLocked();
    RetrySourceTableRetirementsLocked();
  }
  CollectProtectedBlocksArg resume;
  resume.set_dead_node_id(dead.physical_node_id);
  resume.set_dead_boot_inc(dead.boot_inc);
  resume.set_takeover_epoch(epoch);
  resume.set_resume_gc(true);
  for (const auto& peer : compute_nodes_) {
    if (peer.node_id == self.physical_node_id) continue;
    CollectProtectedBlocksReply reply;
    std::string error;
    if (!FailoverSyncCall(peer.client,
                          &XzxzServiceTest::Stub::CollectProtectedBlocks,
                          resume, &reply, &error) ||
        !reply.error().empty() ||
        reply.survivor_boot() != follower_boot_incarnations_.at(peer.node_id))
      return Status::IOError("resume survivor GC", error + reply.error());
  }
  ResumeTakeoverGc();
  return Status::OK();
}

void DBImpl::ResumeTakeoverGc() {
  for (const auto& peer : *SnapshotSlotOwners()) {
    if (auto owner = GetReplicaSlotOwner(peer.slot))
      owner->SetFrozen(false, peer.owner_epoch);
  }
  gc_reclaim_paused_.store(false);
  if (type == kMain) {
    MutexLock lock(&mutex_);
    obsolete_files_initialized_ = true;
    RequestObsoleteFilesCleanup();
    gc_background_thread_ = std::thread(&DBImpl::GcBackgroundLoop, this);
  }
}

Status DBImpl::RecoverMainRouting(ProcessIdentity old_main,
                                  RoutingCheckpointTracker& checkpoint,
                                  PublishRecords& records,
                                  CollectProtectedBlocksReply& recovered) {
  CollectProtectedBlocksArg request;
  request.set_dead_node_id(old_main.physical_node_id);
  request.set_dead_boot_inc(old_main.boot_inc);
  request.set_takeover_epoch(main_authority_.authority_epoch);
  request.set_fence_only(true);
  auto survivors = std::make_shared<ExecutorPeers>();
  for (const auto& peer : compute_nodes_) {
    if (peer.node_id == LocalProcessIdentity().physical_node_id) continue;
    CollectProtectedBlocksReply reply;
    std::string error;
    if (!FailoverSyncCall(peer.client,
                          &XzxzServiceTest::Stub::CollectProtectedBlocks,
                          request, &reply, &error, std::chrono::seconds(120)) ||
        !reply.error().empty())
      return Status::IOError("freeze survivor", error + reply.error());
    const auto route = std::find_if(
        checkpoint.entries.begin(), checkpoint.entries.end(),
        [&](const auto& e) { return e.physical_node_id == peer.node_id; });
    if (survivors->empty())
      storage_failover_epoch_.store(reply.storage_epoch());
    if (reply.storage_epoch() != storage_failover_epoch_)
      return Status::Corruption("inconsistent survivor storage epochs");
    if (route == checkpoint.entries.end() || !reply.survivor_boot() ||
        reply.survivor_boot() != route->boot_inc)
      return Status::Corruption("survivor boot mismatch");
    auto binding = spdk_env_->VerifyComputeBinding(
        peer.node_id, reply.survivor_boot(), peer.ip);
    if (!binding.ok()) return binding;
    for (const auto& [slot, epoch] : reply.slot_owner_epochs()) {
      auto& observed = (*recovered.mutable_slot_owner_epochs())[slot];
      if (observed && observed != epoch)
        return Status::Corruption("conflicting replica epochs");
      observed = epoch;
    }
    recovered.set_copy_watermark(
        std::max(recovered.copy_watermark(), reply.copy_watermark()));
    client_follower_node_ids_.push_back(peer.node_id);
    grpc_to_client_node.push_back(peer.client);
    explicit_live_followers_.insert(peer.node_id);
    survivors->push_back(peer);
    follower_boot_incarnations_[peer.node_id] = reply.survivor_boot();
    for (const auto& record : reply.retained_windows()) {
      if (checkpoint.IsWindowCovered(record.window_id())) continue;
      if (std::none_of(record.participants().begin(),
                       record.participants().end(), [&](const auto& p) {
                         return p.physical_node_id() == peer.node_id &&
                                p.boot_inc() == reply.survivor_boot();
                       }))
        return Status::Corruption("invalid publish witness");
      auto [it, inserted] = records.emplace(record.window_id(), record);
      if (!inserted &&
          it->second.SerializeAsString() != record.SerializeAsString())
        return Status::Corruption("conflicting publish witnesses");
    }
  }
  executor_peers_ = survivors;
  auto routing = std::make_shared<ActiveRangeMap>();
  MutexLock lock(&mutex_);
  auto s = AdjudicateWindows(checkpoint, records, old_main, main_authority_,
                             *routing, wal_retention_by_owner_);
  if (!s.ok()) return s;
  all_nodes.resize(compute_nodes_.size());
  for (const auto& peer : compute_nodes_) {
    const auto* route = routing->FindNode(peer.node_id);
    if (!route || static_cast<size_t>(route->node_index) >= all_nodes.size())
      return Status::Corruption("invalid takeover owner");
    auto& node = all_nodes[route->node_index];
    node.physical_node_id = peer.node_id;
    node.grpc_client_to_db_node = peer.client;
    node.UpdateRangeBounds(*route);
  }
  const auto& next = *routing->FindNode(main_authority_.main_node_id);
  windows_.Restore(checkpoint);
  writer_context_ = std::make_shared<WriterContext>(next.writer_generation);
  writer_resources_[0] = writer_context_;
  {
    MutexLock view(&writer_admission_view_mu_);
    writer_admission_view_[0] = writer_context_;
  }
  writer_context_->shard =
      std::make_shared<ShardRoutingDelta>(next.RoutingDelta());
  PublishActiveRangeMap(std::move(routing));
  return Status::OK();
}

Status DBImpl::RecoverMainTables(ProcessIdentity old_main,
                                 const ReplicaMemHarvestMerger& merger,
                                 uint64_t cutoff) {
  MutexLock lock(&mutex_);
  VersionEdit edit;
  const auto self = LocalProcessIdentity();
  uint64_t recovered = 0;
  uint64_t pending_wal = UINT64_MAX;
  uint64_t pending_high = 0;
  MemTable* pending = nullptr;
  auto release_pending = gsl::finally([&] {
    if (pending) pending->Unref();
  });
  SkipCopyRpcFanoutGuard no_copy_register;
  for (const auto& key : merger.RecoveryOrder()) {
    const auto [id, epoch, seq, boot] = key;
    if (id != old_main.physical_node_id || boot != old_main.boot_inc ||
        merger.IsCompleted(key, versions_->SourceTableCompletions()))
      continue;
    const auto& binding = merger.TableBinding(key);
    if (binding.wal_file_number >= versions_->ManifestFileNumber())
      return Status::Corruption("unleased old main WAL");
    if (!merger.ContiguousPrefixEnd(key)) continue;
    if (ShouldDeferFlushInstallLocked(self.physical_node_id,
                                      binding.writer_generation)) {
      if (binding.writer_generation != writer_context_->generation)
        return Status::Corruption("unexpected recovered writer generation");
      if (!pending) {
        pending = new MemTable(internal_comparator_);
        pending->Ref();
      }
      pending_wal = std::min(pending_wal, binding.wal_file_number);
      auto s = merger.ReplayPrefix(key, pending, &pending_high);
      if (!s.ok()) return s;
      continue;
    }
    auto* mem = new MemTable(internal_comparator_);
    mem->Ref();
    auto release = gsl::finally([&] { mem->Unref(); });
    uint64_t high = 0;
    auto s = merger.ReplayPrefix(key, mem, &high);
    if (!s.ok()) return s;
    if (!high) continue;
    VersionEdit table;
    s = WriteLevel0Table(mem, &table, true);
    if (!s.ok()) return s;
    if (table.new_files_.size() != 1)
      return Status::Corruption("empty recovery L0");
    std::set<ProcessIdentity> holders;
    for (const auto& [node, inc] : follower_boot_incarnations_)
      holders.insert({node, inc});
    AddSourceTableCompletion(&table, {{id, boot, seq}, 0, epoch, true},
                             *slot_owners_, holders);
    edit.SetSourceTableCompletion(
        table.SourceTableCompletions().begin()->second);
    versions_->StampL0File(&table.new_files_.front().second);
    edit.new_files_.push_back(std::move(table.new_files_.front()));
    recovered = std::max(recovered, high);
  }
  const auto floor = owner_sequences_.TakeoverFloor(
      old_main.physical_node_id, std::max({cutoff, recovered, pending_high}));
  if (floor >= kMaxSequenceNumber ||
      last_completed_client_edit_id_ == UINT64_MAX)
    return Status::Corruption("takeover sequence exhausted");
  {
    MutexLock admission(&writer_context_->admission_mu);
    writer_context_->PublishSequenceFloor(*versions_, floor);
  }
  auto s = InitializeEmptyWriterResources(*writer_context_);
  if (!s.ok()) return s;
  if (pending) {
    if (pending_wal < versions_->EffectiveLogNumber())
      return Status::Corruption("recovered writer WAL below durable floor");
    writer_context_->imms.push_back(
        {.mem = std::exchange(pending, nullptr),
         .max_sequence = pending_high,
         .next_log_number = writer_context_->logfile_number,
         .old_logfile_number = pending_wal});
    writer_context_->has_imm = true;
  }
  edit.SetLogNumber(std::min(pending_wal, writer_context_->logfile_number));
  edit.owner_max_installed_sequences_[old_main.physical_node_id] = recovered;
  edit.owner_max_installed_sequences_[self.physical_node_id] = floor;
  edit.manifest_edit_id_ = last_completed_client_edit_id_ + 1;
  s = versions_->LogAndApply(&edit, &mutex_);
  if (s.ok()) {
    last_completed_client_edit_id_ = versions_->DurableEditId();
    owner_sequences_.max_installed_sequence =
        versions_->OwnerMaxInstalledSequences();
    MarkHandoffSourceFlushedLocked(self.physical_node_id,
                                   writer_context_->shard->shard_epoch());
    RestoreHandoffPinsLocked();
  }
  return s;
}

Status DBImpl::ReplicateTakeoverImm() {
  if (!writer_context_->HasImm()) return Status::OK();
#ifdef REPLICA_MEM
  const auto& imm = writer_context_->imms.front();
  const auto binding = BindReplicaMemTable(imm.mem, writer_context_->generation,
                                           imm.old_logfile_number);
  if (binding->targets.empty())
    return Status::Aborted("no takeover replica target");
  ReplicaMemRecoveryGroup group;
  auto s = group.Seed(imm.mem);
  if (!s.ok()) return s;
  if (group.frames.empty()) return Status::OK();
  const auto self = LocalProcessIdentity();
  ReplicaMemHarvestMerger replica;
  s = replica.Ingest({self.physical_node_id, binding->config_epoch,
                      imm.mem->ReplicaSeq(), self.boot_inc},
                     self.physical_node_id, 0, group.frames,
                     group.meta.batch_count(),
                     {binding->writer_generation, binding->wal_file_number});
  if (!s.ok()) return s;
  return RepairReplicaMem(std::nullopt, replica);
#else
  return Status::Aborted("missing takeover replication");
#endif
}

UpdateReplicaTopologyArg DBImpl::ReplicaTopologyUpdate() {
  uint64_t epoch;
  std::shared_ptr<const SlotOwners> slots;
  const auto executors = SnapshotExecutorPeers(&epoch, &slots);
  UpdateReplicaTopologyArg arg;
  arg.set_config_epoch(epoch);
  {
    MutexLock lock(&mutex_);
    arg.set_membership_epoch(membership_.membership_epoch);
    for (const auto id : my_config::g_xz_config.GetComputeNodeIds()) {
      if (std::find(membership_.ordered_compute_node_ids.begin(),
                    membership_.ordered_compute_node_ids.end(),
                    id) != membership_.ordered_compute_node_ids.end()) {
        arg.add_live_compute_node_ids(id);
      }
    }
  }
  for (const auto& peer : *executors) arg.add_executor_node_ids(peer.node_id);
  for (const auto& owner : *slots) {
    arg.add_slot_ids(owner.slot);
    arg.add_slot_owner_node_ids(owner.owner_node_id);
    arg.add_slot_owner_epochs(owner.owner_epoch);
  }
  return arg;
}

Status DBImpl::UpdateReplicaTopologyLocal(const UpdateReplicaTopologyArg& arg) {
  if (arg.executor_node_ids().empty() ||
      arg.slot_ids_size() != arg.slot_owner_node_ids_size() ||
      arg.slot_ids_size() != arg.slot_owner_epochs_size()) {
    return Status::InvalidArgument("invalid replica topology shape");
  }
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  const bool has_failure = arg.failure_op_id() != 0;
  const std::vector<uint32_t> live(arg.live_compute_node_ids().begin(),
                                   arg.live_compute_node_ids().end());
  ClusterMembership published_membership;
  const Status valid =
      BuildMembership(live, published_main_node_id_, config::kPlannerOwnerCount,
                      arg.membership_epoch(), &published_membership);
  if (!valid.ok()) return valid;
  if (std::find(live.begin(), live.end(), self) == live.end() ||
      (has_failure &&
       (arg.failed_boot_inc() == 0 ||
        std::find(live.begin(), live.end(), arg.failed_node_id()) !=
            live.end() ||
        std::find(compute_node_ids_.begin(), compute_node_ids_.end(),
                  arg.failed_node_id()) == compute_node_ids_.end()))) {
    return Status::InvalidArgument("invalid live compute topology");
  }
  std::unique_lock<std::mutex> lock(topology_mu_);
  const auto current_epoch =
      replica_config_epoch_.load(std::memory_order_relaxed);
  if (arg.config_epoch() < current_epoch) {
    return Status::InvalidArgument("stale replica topology epoch");
  }
  auto find_peer = [&](uint32_t id) {
    return std::find_if(compute_nodes_.begin(), compute_nodes_.end(),
                        [id](const ComputePeer& p) { return p.node_id == id; });
  };
  auto executors = std::make_shared<ExecutorPeers>();
  auto slots = std::make_shared<SlotOwners>();
  std::set<uint32_t> executor_ids;
  std::set<int> slot_ids;
  for (uint32_t id : arg.executor_node_ids()) {
    const auto p = find_peer(id);
    if (p == compute_nodes_.end() || !executor_ids.insert(id).second ||
        dead_replica_compute_nodes_.contains(id) ||
        std::find(live.begin(), live.end(), id) == live.end()) {
      return Status::InvalidArgument("invalid replica executor");
    }
    executors->push_back(*p);
  }
  if (!executor_ids.contains(self)) {
    return Status::InvalidArgument(
        "replica topology excludes this compute node");
  }
  for (int i = 0; i < arg.slot_ids_size(); ++i) {
    const int slot = arg.slot_ids(i);
    const auto p = find_peer(arg.slot_owner_node_ids(i));
    const uint64_t epoch = arg.slot_owner_epochs(i);
    if (slot_envs_.find(slot) == slot_envs_.end() ||
        !slot_ids.insert(slot).second || p == compute_nodes_.end() ||
        epoch == 0) {
      return Status::InvalidArgument("invalid replica slot owner");
    }
    const auto previous = std::find_if(
        slot_owners_->begin(), slot_owners_->end(),
        [slot](const SlotOwnerPeer& owner) { return owner.slot == slot; });
    if (previous != slot_owners_->end() &&
        (epoch < previous->owner_epoch ||
         (epoch == previous->owner_epoch &&
          p->node_id != previous->owner_node_id))) {
      return Status::InvalidArgument("stale replica slot owner");
    }
    slots->push_back(SlotOwnerPeer{slot, p->node_id, epoch, p->client});
  }
  if (arg.config_epoch() == current_epoch) {
    if (executor_peers_->size() != executors->size() ||
        slot_owners_->size() != slots->size() ||
        !std::equal(executors->begin(), executors->end(),
                    executor_peers_->begin(),
                    [](const auto& a, const auto& b) {
                      return a.node_id == b.node_id;
                    }) ||
        !std::equal(slots->begin(), slots->end(), slot_owners_->begin(),
                    [](const auto& a, const auto& b) {
                      return a.slot == b.slot &&
                             a.owner_node_id == b.owner_node_id &&
                             a.owner_epoch == b.owner_epoch;
                    })) {
      return Status::InvalidArgument(
          "conflicting replica topology at same epoch");
    }
  }
  if (has_failure) {
    if (!ConfirmComputeFailure({arg.failed_node_id(), arg.failed_boot_inc(),
                                arg.failure_op_id()})) {
      return Status::InvalidArgument("conflicting compute failure");
    }
    dead_replica_compute_nodes_.insert(arg.failed_node_id());
  }
  if (arg.config_epoch() != current_epoch) {
    replica_topology_history_.emplace(
        current_epoch, std::make_pair(executor_peers_, slot_owners_));
    executor_peers_ = std::move(executors);
    slot_owners_ = std::move(slots);
    replica_config_epoch_.store(arg.config_epoch(), std::memory_order_release);
  }
  const auto published = slot_owners_;
  if (type == kMain && spdk_env_ != nullptr) {
    for (const auto& peer : *published) {
      spdk_env_->AuthorizeCommittedRetirement(peer.slot, peer.owner_node_id);
    }
  }
  lock.unlock();
  if (has_failure) {
    const auto failed = std::find_if(
        compute_nodes_.begin(), compute_nodes_.end(),
        [&](const auto& peer) { return peer.node_id == arg.failed_node_id(); });
    if (failed != compute_nodes_.end()) {
      XzGrpcCancelPeer(failed->ip + ":" + std::to_string(failed->port));
    }
    for (auto& node : all_nodes) {
      if (node.physical_node_id != arg.failed_node_id()) continue;
      node.grpc_client_to_db_node->CancelActiveCalls();
      break;
    }
  }
  std::vector<StagedAddL0Obligation> removed_add_l0;
  {
    MutexLock l(&mutex_);
    if (arg.membership_epoch() >= membership_.membership_epoch) {
      if (arg.membership_epoch() == membership_.membership_epoch &&
          published_membership.ordered_compute_node_ids !=
              membership_.ordered_compute_node_ids) {
        return Status::InvalidArgument("conflicting compute membership epoch");
      }
      if (arg.membership_epoch() != membership_.membership_epoch) {
        const auto status =
            BuildAndPublishMembership(live, arg.membership_epoch());
        if (!status.ok()) return status;
      }
      std::lock_guard membership_lock(membership_live_mu_);
      explicit_live_followers_ = std::set<uint32_t>(live.begin(), live.end());
      explicit_live_followers_.erase(self);
    }
    const_cast<Options&>(options_).copy_cnt =
        static_cast<int>(published->size());
    if (type == kMain) {
      const auto persisted = PublishMainTopology();
      if (!persisted.ok()) return persisted;
      if (auto* wait = static_cast<CopySyncWait*>(rpc_objects_.Lookup(
              active_copy_sync_, RpcObjectKind::kCopySync))) {
        for (const auto& peer : *published) {
          auto it = wait->pending_slots.find(peer.slot);
          if (it != wait->pending_slots.end() &&
              it->second < peer.owner_epoch) {
            it->second = peer.owner_epoch;
          }
        }
      }
      RefreshSurvivingCompletionHoldersLocked();
      TakeRemovedAddL0Locked(*published, &removed_add_l0);
      UpdateFollowerPropagationLocked();
      WakePropagationLocked();
    }
  }
  ReleaseStagedAddL0(std::move(removed_add_l0));
  client_liveness_cv_.notify_all();
  for (const auto& peer : *published) {
    if (peer.owner_node_id != self) continue;
    const auto owner = GetReplicaSlotOwner(peer.slot);
    if (owner && owner->owner_epoch() == peer.owner_epoch) {
      owner->SetFrozen(storage_failover_frozen_.load(std::memory_order_relaxed),
                       peer.owner_epoch);
    }
  }
  if (has_failure && type != kMain) {
    return WaitForExecutorDrain(
        {arg.failed_node_id(), arg.failed_boot_inc(), arg.failure_op_id()});
  }
  return Status::OK();
}

Status DBImpl::BroadcastReplicaTopology(const UpdateReplicaTopologyArg& arg) {
  const Status local = UpdateReplicaTopologyLocal(arg);
  if (!local.ok()) return local;
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  std::vector<std::pair<uint32_t, std::future<Status>>> calls;
  for (const auto& peer : compute_nodes_) {
    if (peer.node_id == self || !IsComputeNodeExplicitlyLive(peer.node_id))
      continue;
    calls.emplace_back(
        peer.node_id, std::async(std::launch::async, [&, client = peer.client] {
          UpdateReplicaTopologyReply reply;
          std::string error;
          if (!FailoverSyncCall(client,
                                &XzxzServiceTest::Stub::UpdateReplicaTopology,
                                arg, &reply, &error) ||
              !reply.error().empty()) {
            return Status::IOError("broadcast replica topology",
                                   error + reply.error());
          }
          return Status::OK();
        }));
  }
  Status result;
  for (auto& [node, call] : calls) {
    const Status s = call.get();
    if (!s.ok() && IsComputeNodeExplicitlyLive(node)) result = s;
  }
  return result;
}

bool DBImpl::ConfirmComputeFailure(const ConfirmedComputeFailure& failure,
                                   bool main_takeover) {
  std::lock_guard lock(executor_outputs_mu_);
  const auto [it, inserted] =
      confirmed_compute_failures_.try_emplace(failure.dead_node_id, failure);
  auto& known = it->second;
  if (inserted || (known.dead_boot_inc == failure.dead_boot_inc &&
                   known.failure_op_id == failure.failure_op_id))
    return true;
  if (!main_takeover || known.failure_op_id >= failure.failure_op_id ||
      known.previous_main_boots.contains(failure.dead_boot_inc))
    return false;
  if (known.dead_boot_inc != failure.dead_boot_inc)
    known.previous_main_boots.insert(known.dead_boot_inc);
  known.dead_boot_inc = failure.dead_boot_inc;
  known.failure_op_id = failure.failure_op_id;
  return true;
}

Status DBImpl::WaitForExecutorDrain(const ConfirmedComputeFailure& failure) {
  const ExecutorOwner owner{failure.dead_node_id, failure.dead_boot_inc};
  std::unique_lock lock(executor_outputs_mu_);
  const auto known = confirmed_compute_failures_.find(owner.first);
  if (known == confirmed_compute_failures_.end() ||
      known->second.dead_boot_inc != owner.second ||
      known->second.failure_op_id != failure.failure_op_id) {
    return Status::InvalidArgument("compute failure is not confirmed");
  }
  if (!executor_activities_.WaitForIdle(
          lock, owner,
          std::chrono::seconds(kAddReplicaSubcompactionQuiesceTimeoutSec))) {
    return Status::IOError("compute executor drain timed out");
  }
  return Status::OK();
}

void DBImpl::SettleSubworkOutput(Env* env, SlotCopyState& state,
                                 const std::set<CompactionAttempt>& attempts,
                                 bool takeover, CompactionAttempt attempt,
                                 SubworkOutputReceipt& receipt,
                                 SettleSurvivingExecutorOutputsReply* reply) {
  if (takeover ? !attempts.contains(attempt) : attempts.contains(attempt)) {
    reply->set_preserved_committed_receipts(
        reply->preserved_committed_receipts() + 1);
    return;
  }
  const auto count = receipt.allocated_extents.size();
  DeallocateReplicaSstBlocks(state, receipt.storage_slot,
                             receipt.storage_generation,
                             receipt.allocated_extents, env);
  if (receipt.allocated_extents.empty()) {
    reply->set_reclaimed_subwork_extents(reply->reclaimed_subwork_extents() +
                                         count);
  }
}

Status DBImpl::SettleSstCopyOutput(Env* env, SlotCopyState& state,
                                   const SstCopyOutputKey& key, bool live,
                                   SstCopyOutputReceipt& extents,
                                   SettleSurvivingExecutorOutputsReply* reply) {
  std::lock_guard lock(state.cleanup_mu);
  if (state.rebind_generation.load() != key.storage_generation)
    return Status::OK();
  if (!live) {
    const auto published =
        env->FileExists(TableFileNameEasy("", key.file_number));
    if (!published.ok() && !published.IsNotFound()) return published;
    if (published.IsNotFound()) {
      const auto count = extents.size();
      if (count)
        env->ReturnDataBlockExtents(std::exchange(extents, {}), key.slot);
      reply->set_reclaimed_sst_copy_extents(
          reply->reclaimed_sst_copy_extents() + count);
      return Status::OK();
    }
  }
  reply->set_preserved_committed_receipts(
      reply->preserved_committed_receipts() + 1);
  return Status::OK();
}

void DBImpl::PendingMainCommit::ReclaimAbortedOutputs(
    SlotCopyState& state, Env* env, const std::string& dbname) {
  // Takeover can replay a pending AddReplica before settling old outputs.
  std::lock_guard cleanup(state.cleanup_mu);
  if (state.rebind_generation.load() != storage_generation) return;
  ReclaimCompactionOutputFiles(env, dbname, compact->outputs,
                               compact->storage_slot);
  if (std::none_of(compact->outputs.begin(), compact->outputs.end(),
                   [](const auto& out) { return out.cleanup_uncertain; })) {
    ReclaimCompactionDataBlocks(env, &compact->new_data_extents,
                                compact->storage_slot);
  }
}

void DBImpl::SettleHeldCompactions(const std::set<CompactionAttempt>& aborted) {
  wait_main_.SettleHeldCompactions(mutex_, [&](PendingMainCommit& pending) {
    auto* compact = pending.compact;
    auto* c = compact->compaction;
    const bool committed =
        !aborted.contains({c->reservation_job_id_, c->reservation_attempt_});
    if (!committed) {
      pending.ReclaimAbortedOutputs(slot_copy_state_.at(compact->storage_slot),
                                    spdk_env_, dbname_);
      if (pending.slot && !pending.staging.staging_name.empty()) {
        auto cleanup =
            pending.slot->CleanupUnsealedStaging(pending.staging.staging_name);
        if (!cleanup.ok()) {
          MutexLock lock(&mutex_);
          RecordBackgroundError(cleanup);
        }
      }
    }
    MutexLock lock(&mutex_);
    CleanupCompaction(compact, committed);
    NoteCompactionJobFinished(c);
    c->ReleaseInputs();
    delete c;
  });
}

void DBImpl::HandleSettleSurvivingExecutorOutputs(
    const SettleSurvivingExecutorOutputsArg& request,
    SettleSurvivingExecutorOutputsReply* reply) {
  std::lock_guard settlement(executor_settlement_mu_);
  const ConfirmedComputeFailure failure{
      request.dead_node_id(), request.dead_boot_inc(), request.failure_op_id()};
  const Status drained = WaitForExecutorDrain(failure);
  if (!drained.ok()) {
    reply->set_error(drained.ToString());
    return;
  }
  const ExecutorOwner owner{failure.dead_node_id, failure.dead_boot_inc};
  if (!request.published_slot_files().empty()) {
    std::map<int, std::pair<uint64_t, std::set<uint64_t>>> published;
    for (const auto& slot : request.published_slot_files()) {
      auto& [generation, files] = published[slot.target_slot()];
      generation = slot.storage_generation();
      for (const auto& file : slot.files()) files.insert(file.file_number());
    }
    std::map<SstCopyOutputKey, SstCopyOutputReceipt> copies;
    {
      std::lock_guard lock(executor_outputs_mu_);
      auto sst = sst_copy_output_receipts_.extract(owner);
      if (!sst.empty()) copies = std::move(sst.mapped());
    }
    auto restore = gsl::finally([&] {
      if (copies.empty()) return;
      std::lock_guard lock(executor_outputs_mu_);
      sst_copy_output_receipts_[owner].merge(copies);
    });
    while (!copies.empty()) {
      auto& [key, extents] = *copies.begin();
      if (SlotRebindGeneration(key.slot) == key.storage_generation) {
        const auto snapshot = published.find(key.slot);
        if (snapshot == published.end() ||
            snapshot->second.first != key.storage_generation) {
          reply->set_error(
              "missing authoritative replica files or storage generation");
          return;
        }
        const auto status = SettleSstCopyOutput(
            slot_envs_.at(key.slot).get(), slot_copy_state_.at(key.slot), key,
            snapshot->second.second.contains(key.file_number), extents, reply);
        if (!status.ok()) {
          reply->set_error(status.ToString());
          return;
        }
      }
      copies.erase(copies.begin());
    }
    reply->set_ok(true);
    return;
  }
  const bool takeover = request.has_takeover();
  std::set<CompactionAttempt> attempts;
  for (const auto& attempt : takeover ? request.takeover().aborted_attempts()
                                      : request.committed_attempts()) {
    attempts.emplace(attempt.job_id(), attempt.attempt());
  }
  if (takeover && wait_main_.waiting &&
      failure.failure_op_id == CurrentAuthorityEpoch())
    SettleHeldCompactions(attempts);
  std::map<CompactionAttempt, SubworkOutputReceipt> subwork;
  {
    std::lock_guard lock(executor_outputs_mu_);
    if (sst_copy_output_receipts_.contains(owner)) {
      reply->set_error("replica receipts not settled");
      return;
    }
    auto sub = subwork_output_receipts_.extract(owner);
    if (!sub.empty()) subwork = std::move(sub.mapped());
  }
  for (auto& [attempt, receipt] : subwork) {
    SettleSubworkOutput(spdk_env_, slot_copy_state_.at(receipt.storage_slot),
                        attempts, takeover, attempt, receipt, reply);
  }

  ReleaseExportedVersionsForProcess(
      {failure.dead_node_id, failure.dead_boot_inc});
  reply->set_ok(true);
}

void DBImpl::FillTakeoverSettlement(
    const std::vector<RecoveredReservation>& jobs,
    const std::set<CompactionAttempt>& installed,
    const std::set<CompactionAttempt>& active_subwork_holds,
    SettleSurvivingExecutorOutputsArg* arg) {
  // MANIFEST prunes settled attempts and ledger checkpoints drop released jobs.
  // A surviving executor can still hold their receipts until its next credit
  // RPC. Even an empty abort list must therefore be distinguishable from a live
  // main's complete set of commits.
  auto* takeover = arg->mutable_takeover();
  // The ledger is host-local. Holds survive failover and are released before
  // committed attempts can be pruned from the MANIFEST.
  auto candidates = active_subwork_holds;
  for (const auto& job : jobs) {
    if (job.state != ReservationState::kCommitted)
      candidates.emplace(job.req.job_id, job.req.attempt);
  }
  for (const auto& id : candidates) {
    if (installed.contains(id)) continue;
    auto* out = takeover->add_aborted_attempts();
    out->set_job_id(id.first);
    out->set_attempt(id.second);
  }
}

Status DBImpl::OrchestrateSettleSurvivingExecutorOutputs(
    const ConfirmedComputeFailure& failure,
    const std::vector<RecoveredReservation>* takeover_jobs,
    const std::set<CompactionAttempt>& active_subwork_holds) {
  Status status = WaitForExecutorDrain(failure);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    if (!bg_error_.ok()) return bg_error_;
  }
  SettleSurvivingExecutorOutputsArg arg;
  arg.set_dead_node_id(failure.dead_node_id);
  arg.set_dead_boot_inc(failure.dead_boot_inc);
  arg.set_failure_op_id(failure.failure_op_id);
  const bool takeover = takeover_jobs != nullptr;
  if (takeover) {
    FillTakeoverSettlement(*takeover_jobs,
                           versions_->InstalledCompactionAttempts(),
                           active_subwork_holds, &arg);
  } else {
    for (const auto& [job, attempt] :
         authority_->CommittedAttempts(failure.dead_node_id)) {
      auto* out = arg.add_committed_attempts();
      out->set_job_id(job);
      out->set_attempt(attempt);
    }
  }

  return BroadcastSettlement(arg);
}

Status DBImpl::SettleReplicaCopies(const ConfirmedComputeFailure& failure,
                                   const SlotOwners& old_slots,
                                   const SlotOwners& owners) {
  if (!failure.storage_drained)
    return Status::Aborted("replica storage not drained");
  SettleSurvivingExecutorOutputsArg arg;
  arg.set_dead_node_id(failure.dead_node_id);
  arg.set_dead_boot_inc(failure.dead_boot_inc);
  arg.set_failure_op_id(failure.failure_op_id);
  const uint32_t self = LocalProcessIdentity().physical_node_id;
  std::vector<std::pair<SlotOwnerPeer, RpcObjectHandle>> pinned;
  const auto release_pins = [&] {
    Status released;
    for (const auto& [owner, pin] : pinned) {
      if (owner.owner_node_id == self) {
        UnrefPinnedVersion(pin);
      } else {
        UnrefRemoteVersionArg release;
        UnrefRemoteVersionReply reply;
        std::string error;
        RpcObjectHandleToPb(pin, release.mutable_remote_version());
        if (!FailoverSyncCall(owner.client,
                              &XzxzServiceTest::Stub::UnrefRemoteVersion,
                              release, &reply, &error)) {
          released =
              Status::IOError("release authoritative replica version", error);
        }
      }
    }
    pinned.clear();
    return released;
  };
  auto cleanup = gsl::finally([&] { release_pins(); });
  for (const auto& old : old_slots) {
    if (old.owner_node_id != failure.dead_node_id) continue;
    const auto current =
        std::find_if(owners.begin(), owners.end(),
                     [&](const auto& owner) { return owner.slot == old.slot; });
    if (current == owners.end() ||
        (current->owner_node_id == failure.dead_node_id &&
         self != failure.dead_node_id) ||
        current->owner_epoch <= old.owner_epoch) {
      return Status::IOError("replica takeover has not published an owner");
    }
    RecoverVersionArg request;
    RecoverVersionReply snapshot;
    request.set_for_replica_slot(true);
    request.set_target_slot(old.slot);
    request.set_owner_epoch(current->owner_epoch);
    std::string error;
    if (current->owner_node_id == self) {
      HandleRecoverVersion(request, &snapshot);
    } else if (!FailoverSyncCall(current->client,
                                 &XzxzServiceTest::Stub::RecoverVersion,
                                 request, &snapshot, &error)) {
      return Status::IOError("read authoritative replica version", error);
    }
    if (snapshot.has_remote_version()) {
      pinned.emplace_back(*current,
                          RpcObjectHandleFromPb(snapshot.remote_version()));
    }
    if (!snapshot.has_remote_version() ||
        snapshot.owner_epoch() != current->owner_epoch ||
        !snapshot.replica_mem_error().empty()) {
      return Status::IOError("authoritative replica version unavailable",
                             snapshot.replica_mem_error());
    }
    auto* published = arg.add_published_slot_files();
    published->set_target_slot(old.slot);
    published->set_storage_generation(SlotRebindGeneration(old.slot));
    for (const auto& level : snapshot.file_meta_data_list_list()) {
      for (const auto& live : level.file_meta_data_list())
        published->add_files()->set_file_number(live.number());
    }
  }
  if (arg.published_slot_files().empty()) return Status::OK();
  auto status = BroadcastSettlement(arg);
  if (!status.ok()) return status;
  return release_pins();
}

Status DBImpl::BroadcastSettlement(
    const SettleSurvivingExecutorOutputsArg& arg) {
  Status status;
  const uint32_t self = LocalProcessIdentity().physical_node_id;
  std::vector<std::future<Status>> calls;
  for (const auto& peer : compute_nodes_) {
    if (peer.node_id == self || !IsComputeNodeExplicitlyLive(peer.node_id))
      continue;
    calls.push_back(std::async(std::launch::async, [&, client = peer.client] {
      SettleSurvivingExecutorOutputsReply reply;
      std::string error;
      if (!FailoverSyncCall(
              client, &XzxzServiceTest::Stub::SettleSurvivingExecutorOutputs,
              arg, &reply, &error, std::chrono::seconds(120)) ||
          !reply.ok()) {
        return Status::IOError("settle remote executor outputs",
                               error + reply.error());
      }
      return Status::OK();
    }));
  }
  SettleSurvivingExecutorOutputsReply local;
  HandleSettleSurvivingExecutorOutputs(arg, &local);
  if (!local.ok())
    status = Status::IOError("settle local executor outputs", local.error());
  for (auto& call : calls) {
    const auto settled = call.get();
    if (status.ok()) status = settled;
  }
  return status;
}

void DBImpl::HandleTakeoverReplicaSlot(const TakeoverReplicaSlotArg& request,
                                       TakeoverReplicaSlotReply* reply) {
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  if (request.orchestrate()) {
    if (type != kMain || request.fence_only()) {
      reply->set_error("takeover orchestration requires the coordinator");
      return;
    }
    std::lock_guard<std::mutex> lock(replica_control_mu_);
    if (add_replica_in_progress_) {
      reply->set_error("AddReplica in progress");
      return;
    }
    const Status s = OrchestrateTakeoverReplicaSlot(
        request.slot(), request.new_owner_node_id(), request.new_owner_epoch(),
        request.open_fresh_slot(), reply);
    reply->set_ok(s.ok());
    if (!s.ok()) reply->set_error(s.ToString());
    return;
  }

  const int slot = request.slot();
  const uint64_t epoch = request.new_owner_epoch();
  if (epoch == 0 || slot_envs_.find(slot) == slot_envs_.end() ||
      (!request.fence_only() && request.new_owner_node_id() != self)) {
    reply->set_error("invalid local replica takeover");
    return;
  }

  // Serialize local fencing and opening, without holding the lookup lock
  // while joining workers that can receive completion callbacks.
  std::lock_guard<std::mutex> transition(slot_transition_mu_);
  std::shared_ptr<ReplicaSlotOwner> previous;
  {
    std::lock_guard<std::mutex> lock(owned_slots_mu_);
    auto& fenced = fenced_slot_epochs_[slot];
    const auto it = replica_slots_.find(slot);
    if (!request.fence_only() && it != replica_slots_.end() &&
        it->second->owner_epoch() == epoch) {
      if (it->second->storage_generation() != SlotRebindGeneration(slot)) {
        reply->set_error("replica generation not rebound");
        return;
      }
      it->second->DescribeRecovery(reply);
      reply->set_ok(true);
      return;
    }
    if (!request.fence_only() &&
        (epoch <= fenced ||
         (it != replica_slots_.end() && epoch <= it->second->owner_epoch()))) {
      reply->set_error("stale replica takeover epoch");
      return;
    }
    if (it != replica_slots_.end() && it->second->owner_epoch() <= epoch) {
      previous = std::move(it->second);
      std::erase_if(retired_replica_slots_,
                    [](const auto& entry) { return entry.second.expired(); });
      retired_replica_slots_.emplace_back(slot, previous);
      replica_slots_.erase(it);
      fenced = std::max(fenced, previous->owner_epoch());
    }
    if (request.fence_only()) fenced = std::max(fenced, epoch);
  }
  if (previous) previous->Close();
  if (request.fence_only()) {
    reply->set_owner_epoch(epoch);
    reply->set_ok(true);
    return;
  }
  auto owner = std::make_shared<ReplicaSlotOwner>(this, slot, epoch);
  owner->PausePublish(true);
  Status s = owner->OpenAndRecover(request.open_fresh_slot());
  if (s.ok()) {
    owner->DescribeRecovery(reply);
    if (reply->recovered_watermark() < request.adopt_edit_id()) {
      s = Status::Corruption(
          "replica MANIFEST is behind the acknowledged watermark");
    } else if (request.outbox_epoch() != 0) {
      s = owner->AdoptWatermark(request.outbox_epoch(),
                                reply->recovered_watermark());
    }
  }
  if (!s.ok()) {
    reply->set_error(s.ToString());
    return;
  }
  {
    std::lock_guard<std::mutex> lock(owned_slots_mu_);
    replica_slots_[slot] = owner;
  }
  // The topology broadcast activates publication after the old owner is fenced.
  reply->set_ok(true);
}

Status DBImpl::OpenReplacementSlot(int slot, uint32_t node_id, uint64_t epoch,
                                   bool fresh,
                                   TakeoverReplicaSlotReply* reply) {
  const auto peers = SnapshotExecutorPeers();
  const auto destination = std::find_if(
      peers->begin(), peers->end(),
      [node_id](const ComputePeer& p) { return p.node_id == node_id; });
  if (destination == peers->end() ||
      slot_envs_.find(slot) == slot_envs_.end() || slot == source_copy_) {
    return Status::InvalidArgument(
        "invalid replica takeover destination or slot");
  }
  const auto owners = SnapshotSlotOwners();
  const auto old =
      std::find_if(owners->begin(), owners->end(),
                   [slot](const SlotOwnerPeer& p) { return p.slot == slot; });
  if (!fresh && old == owners->end()) {
    return Status::InvalidArgument("replica slot is outside the topology");
  }
  uint64_t last_epoch = old == owners->end() ? 0 : old->owner_epoch;
  {
    std::lock_guard<std::mutex> lock(owned_slots_mu_);
    last_epoch = std::max(last_epoch, fenced_slot_epochs_[slot]);
  }
  if (last_epoch == std::numeric_limits<uint64_t>::max()) {
    return Status::InvalidArgument("replica owner epoch exhausted");
  }
  epoch = std::max(epoch, last_epoch + 1);
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  TakeoverReplicaSlotArg request;
  request.set_slot(slot);
  request.set_new_owner_node_id(node_id);
  std::string error;
  if (old != owners->end()) {
    request.set_new_owner_epoch(old->owner_epoch);
    request.set_fence_only(true);
    TakeoverReplicaSlotReply fenced;
    if (old->owner_node_id == self) {
      HandleTakeoverReplicaSlot(request, &fenced);
    } else {
      FailoverSyncCall(old->client, &XzxzServiceTest::Stub::TakeoverReplicaSlot,
                       request, &fenced, &error, std::chrono::seconds(2));
    }
    if (!fenced.ok() &&
        std::any_of(peers->begin(), peers->end(), [&](const auto& p) {
          return p.node_id == old->owner_node_id;
        })) {
      return Status::IOError("could not fence live replica owner",
                             error + fenced.error());
    }
  }

  request.set_new_owner_epoch(epoch);
  request.set_fence_only(false);
  request.set_open_fresh_slot(fresh);
  if (!fresh) {
    MutexLock lock(&mutex_);
    const auto ack = copy_acked_watermark_.find(slot);
    if (ack != copy_acked_watermark_.end())
      request.set_adopt_edit_id(ack->second);
    if (ordered_outbox_copy_)
      request.set_outbox_epoch(ordered_outbox_copy_->Epoch());
  }
  if (node_id == self) {
    HandleTakeoverReplicaSlot(request, reply);
  } else if (!FailoverSyncCall(destination->client,
                               &XzxzServiceTest::Stub::TakeoverReplicaSlot,
                               request, reply, &error)) {
    return Status::IOError("open replacement replica owner", error);
  }
  if (!reply->ok() || reply->owner_epoch() != epoch) {
    return Status::IOError("replacement replica owner rejected takeover",
                           reply->error());
  }

  return Status::OK();
}

Status DBImpl::OrchestrateTakeoverReplicaSlot(int slot, uint32_t node_id,
                                              uint64_t epoch, bool fresh,
                                              TakeoverReplicaSlotReply* reply) {
  auto status = OpenReplacementSlot(slot, node_id, epoch, fresh, reply);
  if (!status.ok()) return status;
  epoch = reply->owner_epoch();
  auto update = ReplicaTopologyUpdate();
  update.set_config_epoch(update.config_epoch() + 1);
  int index =
      std::find(update.slot_ids().begin(), update.slot_ids().end(), slot) -
      update.slot_ids().begin();
  if (index == update.slot_ids_size()) {
    update.add_slot_ids(slot);
    update.add_slot_owner_node_ids(node_id);
    update.add_slot_owner_epochs(epoch);
  } else {
    update.set_slot_owner_node_ids(index, node_id);
    update.set_slot_owner_epochs(index, epoch);
  }

  const uint64_t recovered = reply->recovered_watermark();
  const Status broadcast = BroadcastReplicaTopology(update);
  if (!broadcast.ok()) return broadcast;
  const auto owners = SnapshotSlotOwners();
  const auto& replacement = owners->at(index);
  if (fresh) return ReplayStagedAddL0(replacement);
  return ReplayReplicaSlotAfterTakeover(replacement, recovered);
}

Status DBImpl::ReplayReplicaSlotAfterTakeover(const SlotOwnerPeer& owner,
                                              uint64_t recovered) {
  const int slot = owner.slot;
  const uint64_t epoch = owner.owner_epoch;
  RpcObjectHandle active;
  uint64_t active_id = 0;
  int source;
  std::vector<StagedAddL0Obligation> released;
  auto release_staged =
      gsl::finally([&] { ReleaseStagedAddL0(std::move(released)); });
  std::vector<OrderedVersionEdit> replay;
  {
    MutexLock lock(&mutex_);
    if (ordered_outbox_copy_ &&
        recovered >= ordered_outbox_copy_->NextEditId()) {
      return Status::Corruption("recovered replica watermark exceeds outbox");
    }
    const auto* wait = static_cast<CopySyncWait*>(
        rpc_objects_.Lookup(active_copy_sync_, RpcObjectKind::kCopySync));
    if (wait != nullptr && wait->pending_slots.contains(slot) &&
        wait->pending_slots.at(slot) == epoch) {
      active = active_copy_sync_;
      active_id = active_copy_edit_id_;
    }
    source = source_copy_;
    AcknowledgeCopyWatermarkLocked(slot, recovered, &released);
    if (ordered_outbox_copy_) {
      const uint64_t next = ordered_outbox_copy_->NextEditId();
      if (recovered + 1 < next) {
        const Status s =
            ordered_outbox_copy_->GetEdits(recovered + 1, next - 1, &replay);
        if (!s.ok()) return s;
        if (replay.size() != next - 1 - recovered) {
          return Status::Corruption(
              "replica replay range is absent from the outbox");
        }
      }
    }
  }
  if (!active.empty() && recovered >= active_id) {
    UnrefDataForCopyArg complete;
    RpcObjectHandleToPb(active, complete.mutable_copy_sync());
    complete.set_storage_slot(slot);
    complete.set_owner_epoch(epoch);
    DoUnrefDataForCopy(complete);
  }
  for (const auto& edit : replay) {
    SyncVersionArg sync;
    sync.set_target_slot(slot);
    sync.set_owner_epoch(epoch);
    sync.set_source_copy(source);
    OrderedVersionEditToPb(edit, sync.mutable_ordered_edit(), true);
    if (edit.edit_id == active_id)
      RpcObjectHandleToPb(active, sync.mutable_copy_sync());
    SyncVersionReply accepted;
    std::string error;
    if (owner.owner_node_id ==
        self_compute_id_.load(std::memory_order_relaxed)) {
      if (auto local = GetReplicaSlotOwner(slot))
        local->HandleSyncVersion(sync, &accepted);
    } else if (!FailoverSyncCall(owner.client,
                                 &XzxzServiceTest::Stub::SyncVersion, sync,
                                 &accepted, &error)) {
      return Status::IOError("replacement replica owner rejected replay",
                             error);
    }
    if (accepted.owner_epoch() != epoch ||
        std::max(accepted.accepted_edit_id(), accepted.applied_watermark()) <
            edit.edit_id) {
      return Status::IOError("replacement replica owner rejected replay",
                             error);
    }
  }
  return ReplayStagedAddL0(owner);
}

Status DBImpl::PrepareFailureWindows(
    std::vector<ReshardWindows::Window>& related) {
  {
    std::unique_lock lock(windows_.mu);
    if (!windows_.changed.wait_for(lock, kXzGrpcDefaultTimeout, [&] {
          return std::ranges::none_of(related,
                                      [](const auto& w) { return w->running; });
        }))
      return Status::Aborted("related windows did not quiesce");
    std::erase_if(related, [&](const auto& w) {
      return !windows_.active.contains(w->map.generation);
    });
  }
  return ReshardWindows::PrepareFailure(
      related, [&](auto& window) { return CancelWindow(window); },
      [&](auto& window) { return PublishWindow(window); });
}

Status DBImpl::SettleSurvivingWriterGenerationAfterFailure(
    uint32_t dead, const std::vector<ReshardWindows::Window>& related) {
  const auto follower = std::find(client_follower_node_ids_.begin(),
                                  client_follower_node_ids_.end(), dead);
  if (follower == client_follower_node_ids_.end()) {
    return Status::InvalidArgument("failed writer is not a secondary");
  }
  {
    MutexLock lock(&mutex_);
    const auto pin = wal_retention_by_owner_.find(dead);
    if (pin != wal_retention_by_owner_.end()) {
      const auto expected = pin->second;
      ReleaseWalRetention(wal_retention_by_owner_, dead, expected);
      background_work_finished_signal_.SignalAll();
    }
  }

  auto status = SettleWindows(related, dead);
  if (!status.ok()) return status;
  uint64_t recovered_sequence;
  {
    std::lock_guard lock(executor_outputs_mu_);
    recovered_sequence =
        confirmed_compute_failures_.at(dead).recovered_sequence;
  }
  {
    MutexLock lock(&mutex_);
    recovered_sequence =
        owner_sequences_.TakeoverFloor(dead, recovered_sequence);
  }
  auto map = SnapshotActiveRangeMap();
  const auto* source = map->FindNode(dead);
  if (source) {
    const auto index = source - map->entries.data();
    const size_t taker = index == 0 ? 0 : index - 1;
    auto next =
        map->BuildAfterNodeRemoval(dead, map->generation, recovered_sequence);
    status = ExecuteReshardWindow(*map, std::move(next), recovered_sequence,
                                  taker, taker + 1)
                 .status;
    if (!status.ok()) return status;
  }
  // A retry may find that Publish already removed the failed owner. Do not
  // unfreeze the taker until Finish has also made that removal durable.
  const auto checkpoint = std::atomic_load(&persisted_checkpoint_);
  if (checkpoint->entries.empty() ||
      std::any_of(checkpoint->entries.begin(), checkpoint->entries.end(),
                  [dead](const auto& entry) {
                    return entry.physical_node_id == dead;
                  })) {
    return Status::Aborted("takeover routing checkpoint incomplete");
  }
  {
    std::lock_guard lock(windows_.mu);
    windows_.frozen.clear();
  }
  {
    std::lock_guard lock(sample_mu_);
    reshard_planner_.Reset();
  }
  round_ready_.notify_one();
  return Status::OK();
}

bool FailComputeWorker::Submit(std::function<void(bool)> work) {
  std::lock_guard lock(mutex_);
  if (closing_) return false;
  queue_.push_back(std::move(work));
  if (!worker_.joinable()) worker_ = std::thread(&FailComputeWorker::Run, this);
  cv_.notify_one();
  return true;
}

void FailComputeWorker::Close() {
  {
    std::lock_guard lock(mutex_);
    closing_ = true;
  }
  cv_.notify_one();
  if (worker_.joinable()) worker_.join();
}

void FailComputeWorker::Run() {
  BIND_TO_NUMA_1();
  pthread_setname_np(pthread_self(), "fail_compute");
  std::unique_lock lock(mutex_);
  for (;;) {
    cv_.wait(lock, [this] { return closing_ || !queue_.empty(); });
    if (queue_.empty()) return;
    const bool closing = closing_;
    auto work = std::move(queue_.front());
    queue_.pop_front();
    lock.unlock();
    work(closing);
    lock.lock();
  }
}

void DBImpl::DeferFailComputeNode(const FailComputeNodeArg& request,
                                  FailComputeNodeReply* reply,
                                  XzGrpcDeferredCompletion completion) {
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion), [reply](const Status& status) {
        if (!status.ok()) reply->set_error(status.ToString());
      });
  if (!fail_compute_worker_.Submit(
          [this, request, reply, finish](bool closing) {
            if (closing || shutting_down_) {
              finish->Complete(Status::Aborted("DB is shutting down"));
              return;
            }
            HandleFailComputeNode(request, reply);
            finish->Complete(Status::OK());
          })) {
    finish->Complete(Status::Aborted("DB is shutting down"));
  }
}

bool DBImpl::IsRoutingInstanceLive(uint32_t node, uint64_t boot) {
  if (node == self_compute_id_.load(std::memory_order_relaxed))
    return boot == ProcessBootInc();
  if (IsExecutorFenced({node, boot})) return false;
  std::lock_guard lock(membership_live_mu_);
  const auto it = follower_boot_incarnations_.find(node);
  return explicit_live_followers_.contains(node) &&
         it != follower_boot_incarnations_.end() && it->second == boot;
}

bool DBImpl::IsExecutorFenced(ExecutorOwner owner) {
  std::lock_guard lock(executor_outputs_mu_);
  return IsExecutorFencedLocked(owner);
}

bool DBImpl::IsExecutorFencedLocked(ExecutorOwner owner) const {
  const auto failure = confirmed_compute_failures_.find(owner.first);
  return failure != confirmed_compute_failures_.end() &&
         failure->second.Fences(owner.second);
}

void DBImpl::HandleFailComputeNode(const FailComputeNodeArg& request,
                                   FailComputeNodeReply* reply) {
  // Standby hosts cannot supply a live ReplicaMem receiver or coordinator.
  if (compute_node_ids_.size() < 2 || type != kMain ||
      request.dead_node_id() ==
          self_compute_id_.load(std::memory_order_relaxed)) {
    reply->set_error(
        "compute failure recovery requires a surviving coordinator");
    return;
  }
  std::lock_guard recovery(fail_compute_mu_);
  const uint32_t dead = request.dead_node_id();
  std::optional<ConfirmedComputeFailure> failure;
  {
    std::lock_guard lock(executor_outputs_mu_);
    const auto recorded = confirmed_compute_failures_.find(dead);
    if (recorded != confirmed_compute_failures_.end()) {
      failure = recorded->second;
      if (failure->settled) {
        reply->set_ok(true);
        return;
      }
    }
  }
  std::shared_ptr<const SlotOwners> slots;
  auto before = SnapshotExecutorPeers(nullptr, &slots);
  const auto was_live = [dead](const auto& peers) {
    return std::any_of(peers.begin(), peers.end(), [dead](const auto& peer) {
      return peer.node_id == dead;
    });
  };
  if (!was_live(*before)) {
    std::lock_guard<std::mutex> guard(topology_mu_);
    const auto entry = std::find_if(
        replica_topology_history_.rbegin(), replica_topology_history_.rend(),
        [&](const auto& item) { return was_live(*item.second.first); });
    if (!dead_replica_compute_nodes_.contains(dead) ||
        entry == replica_topology_history_.rend()) {
      reply->set_error("failed node is outside the live executor topology");
      return;
    }
    before = entry->second.first;
    slots = entry->second.second;
  }
  const auto failed_peer =
      std::find_if(before->begin(), before->end(),
                   [dead](const auto& peer) { return peer.node_id == dead; });
  uint64_t boot = 0;
  {
    std::lock_guard lock(membership_live_mu_);
    const auto entry = follower_boot_incarnations_.find(dead);
    if (entry != follower_boot_incarnations_.end()) boot = entry->second;
  }
  if (failed_peer == before->end() || boot == 0 || spdk_env_ == nullptr) {
    reply->set_error("missing compute drain identity");
    return;
  }
  const ComputePeer failed = *failed_peer;
  if (!failure)
    failure = ConfirmedComputeFailure{dead, boot, next_failure_op_id_++};
  std::vector<ReshardWindows::Window> related;
  {
    std::lock_guard gate(install_gate_);
    std::unique_lock lock(windows_.mu);
    const auto map = SnapshotActiveRangeMap();
    if (!map || (!windows_.frozen.empty() && !windows_.frozen.contains(dead))) {
      reply->set_error("routing unavailable or another takeover pending");
      return;
    }
    const auto* source = map->FindNode(dead);
    if (source && (source->boot_inc != boot || map->entries.size() < 2)) {
      reply->set_error("stale routing incarnation or missing taker");
      return;
    }
    if (failure->dead_boot_inc != boot || !ConfirmComputeFailure(*failure)) {
      reply->set_error("compute failure incarnation changed");
      return;
    }
    if (source) {
      const auto index = source - map->entries.data();
      const auto taker =
          map->entries[index == 0 ? 1 : index - 1].physical_node_id;
      related = windows_.Freeze(dead, taker);
    } else {
      for (const auto& [id, w] : windows_.active) {
        if (w->removed == dead) related.push_back(w);
      }
    }
    lock.unlock();
    {
      std::lock_guard sample_lock(sample_mu_);
      reshard_planner_.Invalidate();
    }
    round_ready_.notify_all();
    authority_->FenceOwner(dead);
  }
  add_replica_abort_.store(true, std::memory_order_release);
  {
    MutexLock lock(&mutex_);
    {
      std::lock_guard membership_lock(membership_live_mu_);
      explicit_live_followers_.erase(dead);
    }
    RefreshSurvivingCompletionHoldersLocked();
    UpdateFollowerPropagationLocked();
    WakePropagationLocked();
    background_work_finished_signal_.SignalAll();
  }
  client_liveness_cv_.notify_all();
  XzGrpcCancelPeer(failed.ip + ":" + std::to_string(failed.port));
  commit_window_cv_.notify_all();
  const auto prepared = PrepareFailureWindows(related);
  if (!prepared.ok()) {
    reply->set_error(prepared.ToString());
    return;
  }
  InterruptAndWaitAddReplica();
  std::lock_guard<std::mutex> lock(replica_control_mu_);
  auto resume_add_replica = gsl::finally([&] {
    if (!shutting_down_.load(std::memory_order_acquire) &&
        !resharding_closing_.load(std::memory_order_acquire)) {
      add_replica_abort_.store(false, std::memory_order_release);
    }
  });
  auto update = ReplicaTopologyUpdate();
  auto latest = SnapshotExecutorPeers();
  if (was_live(*latest)) before = SnapshotExecutorPeers(nullptr, &slots);
  update.set_config_epoch(update.config_epoch() + 1);
  update.set_failed_node_id(dead);
  update.set_failed_boot_inc(boot);
  update.set_failure_op_id(failure->failure_op_id);
  const std::vector<uint32_t> membership_before(
      update.live_compute_node_ids().begin(),
      update.live_compute_node_ids().end());
  update.clear_live_compute_node_ids();
  for (uint32_t node : membership_before) {
    if (node != dead) update.add_live_compute_node_ids(node);
  }
  if (update.live_compute_node_ids_size() != membership_before.size()) {
    update.set_membership_epoch(update.membership_epoch() + 1);
  }
  update.clear_executor_node_ids();
  const auto executors = SnapshotExecutorPeers();
  for (const auto& peer : *executors) {
    if (peer.node_id != dead) update.add_executor_node_ids(peer.node_id);
  }
  const auto broadcast = BroadcastReplicaTopology(update);
  if (!broadcast.ok()) {
    reply->set_error(broadcast.ToString());
    return;
  }
  Status s = WaitForExecutorDrain(*failure);
  if (s.ok()) s = WaitForPendingEditsAfterComputeFailure();
  if (!s.ok()) {
    reply->set_error(s.ToString());
    return;
  }
  if (!failure->storage_drained) {
    const auto drained = spdk_env_->DrainDeadComputeFromStorage(
        dead, boot, failed.ip, spdk_env::BuildComputeHostNqn(dead, boot));
    if (!drained.ok()) {
      reply->set_error(drained.ToString());
      return;
    }
    std::lock_guard lock(executor_outputs_mu_);
    confirmed_compute_failures_.at(dead).storage_drained = true;
  }
  failure->storage_drained = true;
  if (!failure->replica_mem_repaired) {
    const auto live = SnapshotExecutorPeers();
    auto replacements = *SnapshotSlotOwners();
    auto topology = ReplicaTopologyUpdate();
    std::map<int, uint64_t> replay;
    for (const auto& previous : *slots) {
      if (previous.owner_node_id != dead) continue;
      auto owner = std::find_if(replacements.begin(), replacements.end(),
                                [&](const auto& candidate) {
                                  return candidate.slot == previous.slot;
                                });
      if (owner == replacements.end()) {
        reply->set_error("failed replica slot missing from the topology");
        return;
      }
      if (owner->owner_node_id == dead) {
        const auto& next =
            (*live)[static_cast<size_t>(owner->slot) % live->size()];
        TakeoverReplicaSlotReply takeover;
        s = OpenReplacementSlot(owner->slot, next.node_id,
                                owner->owner_epoch + 1, false, &takeover);
        if (!s.ok()) {
          reply->set_error(s.ToString());
          return;
        }
        const auto index = owner - replacements.begin();
        *owner = {previous.slot, next.node_id, takeover.owner_epoch(),
                  next.client};
        topology.set_slot_owner_node_ids(index, next.node_id);
        topology.set_slot_owner_epochs(index, takeover.owner_epoch());
        replay[owner->slot] = takeover.recovered_watermark();
      } else {
        MutexLock lock(&mutex_);
        const auto ack = copy_acked_watermark_.find(owner->slot);
        replay[owner->slot] =
            ack == copy_acked_watermark_.end() ? 0 : ack->second;
      }
    }
    s = SettleReplicaCopies(*failure, *slots, replacements);
    if (s.ok() && !replay.empty()) {
      topology.set_config_epoch(topology.config_epoch() + 1);
      s = BroadcastReplicaTopology(topology);
      for (const auto& owner : replacements) {
        if (s.ok() && replay.contains(owner.slot))
          s = ReplayReplicaSlotAfterTakeover(owner, replay.at(owner.slot));
      }
    }
    if (!s.ok()) {
      reply->set_error(s.ToString());
      return;
    }

    CollectProtectedBlocksArg fence;
    fence.set_dead_node_id(dead);
    fence.set_dead_boot_inc(boot);
    fence.set_failure_op_id(failure->failure_op_id);
    fence.set_fence_only(true);
    std::vector<CollectProtectedBlocksReply> replies;
    s = QuerySurvivingCompute(fence, &replies);
    {
      MutexLock lock(&mutex_);
      versions_->SetSourceTableHarvestInProgress(true);
    }
    const auto finish_harvest = gsl::finally([&] {
      MutexLock lock(&mutex_);
      versions_->SetSourceTableHarvestInProgress(false);
    });
    ReplicaMemHarvestMerger merger;
    if (s.ok()) s = HarvestReplicaMem(&merger);
    if (s.ok()) s = RepairReplicaMem(dead, merger);
    if (s.ok()) s = RecoverDeadComputeReplicaMem(*failure, merger);
    if (s.ok()) {
      {
        std::lock_guard lock(executor_outputs_mu_);
        confirmed_compute_failures_.at(dead).replica_mem_repaired = true;
      }
      NotifyProtectionDrain();
    }
  }
  if (s.ok()) s = SettleSurvivingWriterGenerationAfterFailure(dead, related);
  if (s.ok())
    s = OrchestrateSettleSurvivingExecutorOutputs(*failure, nullptr, {});
  std::vector<CompactionAttempt> aborted;
  if (s.ok()) {
    s = authority_->AbortOwner(dead, &aborted);
    NotifyProtectionDrain();
  }
  if (!aborted.empty()) {
    MutexLock lock(&mutex_);
    versions_->BumpReservationGeneration();
    versions_->Finalize(versions_->current());
    MaybeScheduleCompaction();
  }
  if (!s.ok()) {
    reply->set_error(s.ToString());
    return;
  }
  std::vector<CompactionAttempt> holds;
  {
    std::lock_guard lock(executor_outputs_mu_);
    for (const auto& [attempt, hold] : subwork_holds_) {
      if (hold.owner == dead) holds.push_back(attempt);
    }
  }
  for (const auto& attempt : holds) {
    s = ReleaseSubworkHold(attempt, true);
    if (!s.ok()) {
      reply->set_error(s.ToString());
      return;
    }
  }
  auto dead_leases = authority_->FileNumberLeasesFor({dead, boot});
  {
    std::lock_guard lock(executor_outputs_mu_);
    auto& revoked = confirmed_compute_failures_.at(dead).revoked_leases;
    if (!dead_leases.empty())
      revoked = dead_leases;
    else
      dead_leases = revoked;
  }
  authority_->RevokeLeasesForProcess({dead, boot});
  s = ReclaimDeadComputeUnusedBlocks(dead, boot);
  if (s.ok()) {
    MutexLock lock(&mutex_);
    for (const auto& range : dead_leases) {
      EraseFileNumbersFromPending(&pending_outputs_, range);
    }
    obsolete_directory_sweep_ = {};
    RequestObsoleteFilesCleanup();
  }
  if (s.ok()) s = UnregisterFailedComputeGcHolder({dead, boot});
  if (!s.ok()) {
    reply->set_error(s.ToString());
    return;
  }
  {
    std::lock_guard lock(executor_outputs_mu_);
    confirmed_compute_failures_.at(dead).settled = true;
  }
  reply->set_ok(true);
}

Status DBImpl::FenceReplicaMemSource(uint32_t dead_node_id,
                                     uint64_t dead_boot_inc) {
  ConfirmedComputeFailure failure;
  {
    std::lock_guard lock(executor_outputs_mu_);
    const auto entry = confirmed_compute_failures_.find(dead_node_id);
    if (entry == confirmed_compute_failures_.end() ||
        entry->second.dead_boot_inc != dead_boot_inc) {
      return Status::InvalidArgument(
          "replica memory source failure is not confirmed");
    }
    failure = entry->second;
  }
  return WaitForExecutorDrain(failure);
}

void DBImpl::ReleaseExportedVersionsForProcess(ProcessIdentity dead) {
  std::vector<RpcObjectHandle> handles;
  {
    MutexLock lock(&mutex_);
    for (const auto& [edit_id, pins] : remote_pins_) {
      for (const auto& pin : pins) {
        if (!pin.handle.empty() && pin.recipient == dead)
          handles.push_back(pin.handle);
      }
    }
    for (const auto& [handle, recipient] : recovery_exported_pins_) {
      if (recipient == dead) handles.push_back(handle);
    }
  }
  for (const auto& handle : handles) UnrefPinnedVersion(handle);
}

Status DBImpl::CollectVersionBlocks(Env* env, TableCache* cache,
                                    int primary_slot,
                                    const std::vector<Version*>& pinned,
                                    std::set<uint64_t>* live_primary,
                                    std::map<int, std::set<uint64_t>>* blocks) {
  std::map<int, std::set<uint64_t>> files;
  for (const auto& version : pinned) {
    const int slot = version->GcMeta().pool_incarnation != 0
                         ? version->GcMeta().slot_id
                         : primary_slot;
    if (version->GcMeta().pool_incarnation != 0 &&
        version->GcMeta().pool_incarnation != env->GetPoolIncarnation(slot))
      continue;
    VersionSet::AddLiveFilesFromVersion(version, &files[slot]);
  }
  for (const auto& [slot, numbers] : files) {
    const uint64_t limit = env->GetDataBlockCount(slot);
    for (uint64_t number : numbers) {
      std::vector<uint64_t> offsets;
      const auto status =
          CollectFileDataBlockOffsets(cache, number, 0, slot, limit, &offsets);
      if (!status.ok()) return status;
      (*blocks)[slot].insert(offsets.begin(), offsets.end());
    }
  }
  *live_primary = std::move(files[primary_slot]);
  return Status::OK();
}

Status DBImpl::CollectPendingOutputBlocks(
    Env* slot_env, TableCache* cache, const std::string& dbname,
    int primary_slot, uint64_t primary_limit, const std::set<uint64_t>& pending,
    const std::set<uint64_t>& live_primary,
    std::map<int, std::set<uint64_t>>* blocks) {
  for (uint64_t number : pending) {
    if (live_primary.contains(number)) continue;
    uint64_t size = 0;
    const auto fname = TableFileNameEasy(dbname, number);
    const auto lookup = slot_env->GetFileSize(fname, &size);
    if (lookup.IsNotFound()) continue;
    if (!lookup.ok()) return lookup;
    if (size < Footer::kEncodedLength) continue;
    std::vector<uint64_t> offsets;
    const auto status = CollectFileDataBlockOffsets(
        cache, number, size, primary_slot, primary_limit, &offsets);
    if (status.ok()) {
      (*blocks)[primary_slot].insert(offsets.begin(), offsets.end());
      continue;
    }
    if (status.IsNotFound() || status.IsCorruption()) continue;
    return status;
  }
  return Status::OK();
}

Status DBImpl::CollectLocalProtectedBlocks(
    std::map<int, std::set<uint64_t>>* blocks, bool takeover,
    ProcessIdentity dead, std::set<uint64_t>* retained) {
  std::vector<Version*> pinned;
  std::set<uint64_t> pending;
  int primary_slot;
  {
    std::lock_guard gate(install_gate_);
    MutexLock lock(&mutex_);
    if (storage_failover_frozen_.load(std::memory_order_acquire) != takeover) {
      return Status::Aborted("storage failover interrupted block collection");
    }
    primary_slot = options_.which_copy;
    versions_->SnapshotVersionsLocked(&pinned);
    pending = pending_outputs_;
    if (retained) {
      takeover_file_pins_.AddLiveFiles(*retained);
      for (const auto* edits :
           {&pending_obsolete_edits_, &pending_obsolete_edits_copy_}) {
        for (const auto& edit : *edits)
          retained->insert(edit.deleted_file_numbers.begin(),
                           edit.deleted_file_numbers.end());
      }
    }
  }
  if (retained) {
    if (type == kMain && !takeover) {
      std::lock_guard lock(executor_outputs_mu_);
      for (const auto& range :
           confirmed_compute_failures_.at(dead.physical_node_id).revoked_leases)
        EraseFileNumbersFromPending(&pending, range);
    }
    VersionSet::AddLiveFilesFromVersions(pinned, retained);
    retained->insert(pending.begin(), pending.end());
  }
  auto release = gsl::finally([&] {
    MutexLock lock(&mutex_);
    for (auto* version : pinned) version->Unref();
  });
  // Drain on the owning compute. QuerySurvivingCompute waits for every owner
  // before the main scans staging, including for remotely owned replicas.
  const auto drain = [&](int slot, const std::set<std::string>& holders) {
    const auto pool = spdk_env_->GetPoolIncarnation(slot);
    if (!pool && slot != primary_slot) return Status::OK();
    auto gc = GetOrCreateGcSlot(pool, slot);
    if (!gc) {
      if (slot != primary_slot) return Status::OK();
      return Status::IOError("missing primary GC slot");
    }
    return gc->DrainAdmittedPrefix(
        holders, spdk_env_->GetDataBlockCount(slot),
        [this, slot, pool](uint64_t seq, const std::vector<uint64_t>& offsets,
                           uint32_t batch, bool final_batch) {
          return spdk_env_->ReleaseGcVersionBlocks(slot, pool, seq, offsets,
                                                   batch, final_batch);
        });
  };
  if (type == kMain) {
    const auto status = drain(primary_slot, BuildExpectedPrimaryGcHolders());
    if (!status.ok()) return status;
  }
  std::set<uint64_t> live_primary;
  const auto collected = CollectVersionBlocks(
      spdk_env_, table_cache_, primary_slot, pinned, &live_primary, blocks);
  if (!collected.ok()) return collected;
  const auto outputs = CollectPendingOutputBlocks(
      slot_envs_.at(primary_slot).get(), table_cache_, dbname_, primary_slot,
      spdk_env_->GetDataBlockCount(primary_slot), pending, live_primary,
      blocks);
  if (!outputs.ok()) return outputs;

  std::vector<std::pair<int, std::shared_ptr<ReplicaSlotOwner>>> owners;
  {
    std::lock_guard lock(owned_slots_mu_);
    owners.assign(replica_slots_.begin(), replica_slots_.end());
    for (const auto& [slot, retired] : retired_replica_slots_) {
      if (auto owner = retired.lock())
        owners.emplace_back(slot, std::move(owner));
    }
  }
  for (const auto& [slot, owner] : owners) {
    // Retired owners still protect their pins but cannot release blocks.
    if (GetReplicaSlotOwner(slot) == owner) {
      const auto status = drain(
          slot,
          {VersionBlockGcSlot::SlotOwnerHolderName(
              LocalProcessIdentity().physical_node_id, owner->owner_epoch())});
      if (!status.ok()) return status;
    }
    const auto status =
        owner->CollectProtectedBlocks(&(*blocks)[slot], dead, retained);
    if (!status.ok()) return status;
  }
  {
    std::lock_guard lock(executor_outputs_mu_);
    const auto add = [&](int slot, const auto& extents) {
      auto& protected_blocks = (*blocks)[slot];
      for (const auto& extent : extents) {
        for (uint64_t i = 0; i < extent.count; ++i) {
          protected_blocks.insert(extent.start + i);
        }
      }
    };
    for (const auto& [owner, receipts] : subwork_output_receipts_) {
      for (const auto& [attempt, receipt] : receipts) {
        if (SlotRebindGeneration(receipt.storage_slot) ==
            receipt.storage_generation) {
          add(receipt.storage_slot, receipt.allocated_extents);
        }
      }
    }
    for (const auto& [owner, receipts] : sst_copy_output_receipts_) {
      for (const auto& [key, receipt] : receipts) {
        if (SlotRebindGeneration(key.slot) == key.storage_generation) {
          if (retained) retained->insert(key.file_number);
          add(key.slot, receipt);
        }
      }
    }
  }
  return Status::OK();
}

Status DBImpl::CollectPendingGcBlocks(int slot, uint64_t pool,
                                      std::set<uint64_t>* blocks) {
  auto gc = GetOrCreateGcSlot(pool, slot);
  if (gc == nullptr)
    return Status::IOError("cannot inspect pending version GC");
  const auto staging = gc->RootPath() + "/staging";
  std::vector<std::string> names;
  auto status = gc_zk_->GetChildren(staging, &names,
                                    spdk_env::ZkRequestPriority::kBackground);
  if (!status.ok()) return status;
  const uint64_t limit = spdk_env_->GetDataBlockCount(slot);
  for (const auto& name : names) {
    const auto path = staging + "/" + name;
    std::string record;
    status = gc_zk_->GetNode(path, &record);
    if (status.IsNotFound()) continue;
    if (!status.ok()) return status;
    if (record.empty()) continue;
    if (record.size() <= 29 || record.substr(29) != name) {
      return Status::Corruption("invalid GC staging record");
    }
    const uint32_t count = DecodeFixed32(record.data() + 16);
    const uint64_t block_count = DecodeFixed64(record.data() + 20);
    if (count > block_count || block_count > limit) {
      return Status::Corruption("invalid GC staging size");
    }
    std::vector<std::string> chunks;
    for (uint32_t i = 0; i < count; ++i) {
      status = gc_zk_->GetNode(path + "/chunk_" + std::to_string(i),
                               &chunks.emplace_back());
      if (status.IsNotFound()) {
        std::string latest;
        const auto check = gc_zk_->GetNode(path, &latest);
        if (check.IsNotFound() || (check.ok() && latest != record)) break;
      }
      if (!status.ok()) return status;
    }
    if (!status.ok()) continue;
    std::vector<uint64_t> offsets;
    status = DecodeRetiredOffsetsFromChunks(chunks, count, block_count, limit,
                                            &offsets);
    if (!status.ok()) return status;
    blocks->insert(offsets.begin(), offsets.end());
  }
  return Status::OK();
}

bool DBImpl::WaitMainState::SettleInstalledFlush(WriterContext& context,
                                                 uint64_t seq, uint64_t number,
                                                 std::set<uint64_t>& pending) {
  if (!waiting.load() || !context.HasImm() ||
      context.FrontImm()->ReplicaSeq() != seq || context.flush_tokens.running ||
      context.imms.front().old_logfile || context.imms.front().old_log)
    return false;
  auto held =
      std::find_if(flushes.begin(), flushes.end(), [&](const auto& entry) {
        const auto& [file, flush] = entry;
        return flush.mem_seq == seq && flush.generation == context.generation &&
               (number == 0
                    ? flush.edit.new_files_.empty()
                    : file == number && flush.edit.new_files_.size() == 1 &&
                          flush.edit.new_files_.front().second.number ==
                              number);
      });
  if (held == flushes.end() || !pending.erase(held->first)) return false;
  flushes.erase(held);
  context.awaiting_flush_file = 0;
  context.RetireFrontImm();
  return true;
}

Status DBImpl::WaitMainState::DiscardUninstalledFlushes(
    const TableCache& tables, const std::map<int, Env*>& slots,
    const std::set<uint64_t>& protected_files, port::Mutex& mutex,
    std::set<uint64_t>& pending) {
  if (!waiting.load() || slots.empty())
    return Status::Aborted("unfenced flush cleanup");
  // A flush publishes all slot indexes before ReportFlush. Only the writer
  // owns these grants. No version transition will retire an uninstalled L0.
  for (const auto& [number, held] : flushes) {
    const auto& edit = held.edit;
    if (edit.new_files_.empty()) continue;
    if (edit.new_files_.size() != 1 || edit.new_files_.front().first != 0 ||
        edit.new_files_.front().second.number != number ||
        !edit.deleted_files_.empty() || !pending.contains(number) ||
        protected_files.contains(number)) {
      return Status::Corruption("ambiguous takeover flush",
                                std::to_string(number));
    }
  }

  const auto reclaim = [&](uint64_t number) -> Status {
    const auto name = TableFileName(tables.dbname_, number);
    std::map<int, std::vector<spdk_env::BlockReturnExtent>> returns;
    // Resolve every slot before unlinking any index. Replica offsets and
    // even the encoded index sizes can differ from the primary's.
    size_t count = 0;
    for (const auto& [slot, env] : slots) {
      Options options = tables.options_;
      options.which_copy = slot;
      options.spdk_env = env;
      options.paranoid_checks = true;
      TableCache cache(tables.dbname_, options, 1, nullptr);
      const auto generation = env->GetAllocatorGeneration(slot);
      std::vector<uint64_t> blocks;
      auto s = CollectFileDataBlockOffsets(
          &cache, number, 0, slot, env->GetDataBlockCount(slot), &blocks);
      if (!s.ok()) return s;
      if (blocks.empty() || (count != 0 && blocks.size() != count))
        return Status::Corruption("inconsistent takeover flush indexes", name);
      count = blocks.size();
      auto extents =
          env->GetBlockReturnExtents(std::move(blocks), slot, generation);
      size_t granted = 0;
      for (const auto& extent : extents) granted += extent.count;
      if (granted != count)
        return Status::Aborted("incomplete takeover flush grants", name);
      returns.emplace(slot, std::move(extents));
    }
    for (auto& [slot, extents] : returns) {
      auto* env = slots.at(slot);
      if (env->GetAllocatorGeneration(slot) != extents.front().grant.generation)
        return Status::Aborted("allocator changed during takeover", name);
      auto s = env->RemoveFile(name);
      if (!s.ok()) return s;
      env->ReturnDataBlockExtents(std::move(extents), slot);
    }
    return Status::OK();
  };

  // FreezeForTakeover drained the flush workers. Keep pending outputs
  // pinned and the install gate held while doing storage I/O without mutex_.
  for (const auto& [number, held] : flushes) {
    if (held.edit.new_files_.empty()) continue;
    mutex.Unlock();
    auto status = reclaim(number);
    mutex.Lock();
    if (!status.ok()) return status;
  }
  for (const auto& [number, held] : flushes) pending.erase(number);
  flushes.clear();
  return Status::OK();
}

Status DBImpl::FreezeForTakeover(const CollectProtectedBlocksArg& request,
                                 CollectProtectedBlocksReply* reply) {
  if (type != kClient || !spdk_env_ || !spdk_env_->GetZookeeperClient() ||
      !request.dead_boot_inc() ||
      (request.fence_only() &&
       request.dead_node_id() != compute_node_ids_.front()))
    return Status::InvalidArgument("invalid old main");
  MainAuthorityRecord authority;
  int32_t version;
  auto s =
      spdk_env_->GetZookeeperClient()->ReadMainAuthority(&authority, &version);
  if (!s.ok()) return s;
  if (request.publish_ready()) {
    MutexLock lock(&mutex_);
    if (!wait_main_.waiting || authority.state != MainAuthorityState::kReady ||
        request.takeover_epoch() != authority.authority_epoch ||
        authority_epoch_.load() != authority.authority_epoch ||
        main_authority_.main_node_id != authority.main_node_id ||
        main_authority_.main_boot_inc != authority.main_boot_inc ||
        main_authority_.main_rpc_endpoint != authority.main_rpc_endpoint ||
        membership_.membership_epoch != authority.membership_epoch ||
        membership_.capability_digest != authority.capability_digest ||
        replica_config_epoch_.load() != authority.replica_config_epoch)
      return Status::Aborted("inconsistent ready authority");
    main_authority_ = std::move(authority);
    reply->set_survivor_boot(LocalProcessIdentity().boot_inc);
    ResumeAfterTakeover();
    return Status::OK();
  }
  if (authority.state != MainAuthorityState::kRecovering ||
      authority.authority_epoch != request.takeover_epoch() ||
      authority.replica_config_epoch == UINT64_MAX)
    return Status::Aborted("stale takeover");
  reply->set_survivor_boot(LocalProcessIdentity().boot_inc);
  if (request.resume_gc()) {
    if (!wait_main_.waiting ||
        authority_epoch_.load() != authority.authority_epoch ||
        main_authority_ != authority)
      return Status::Aborted("survivor not synchronized");
    ResumeTakeoverGc();
    return Status::OK();
  }
  if (request.fence_only()) {
    RoutingCheckpoint checkpoint;
    s = spdk_env_->GetZookeeperClient()->ReadRoutingCheckpoint(&checkpoint,
                                                               &version);
    if (!s.ok()) return s;
    if (std::none_of(checkpoint.entries.begin(), checkpoint.entries.end(),
                     [&](const auto& e) {
                       return e.node_index == 0 &&
                              e.physical_node_id == request.dead_node_id() &&
                              e.boot_inc == request.dead_boot_inc();
                     }))
      return Status::Aborted("old main identity mismatch");
    EnterWaitMain();
    gc_reclaim_paused_.store(true);
    for (const auto& peer : *SnapshotSlotOwners())
      (*reply->mutable_slot_owner_epochs())[peer.slot] = peer.owner_epoch;
    for (const auto& [index, state] : slot_copy_state_) {
      if (auto slot = GetReplicaSlotOwner(index)) {
        (*reply->mutable_slot_owner_epochs())[index] = slot->owner_epoch();
        slot->SetFrozen(true, slot->owner_epoch());
        slot->PausePublish(true);
        TakeoverReplicaSlotReply durable;
        slot->DescribeRecovery(&durable);
        reply->set_copy_watermark(
            std::max(reply->copy_watermark(), durable.recovered_watermark()));
      }
    }
    for (auto& [slot, state] : slot_copy_state_) {
      std::unique_lock copy(state.copy_mu);
      if (!state.copy_cv.wait_for(
              copy,
              std::chrono::seconds(kAddReplicaSubcompactionQuiesceTimeoutSec),
              [&active = state.active] { return active == 0; }))
        return Status::IOError("survivor replica copy drain timeout");
      copy.unlock();
      if (!WaitForSlotCompactionIdle(slot,
                                     kAddReplicaSubcompactionQuiesceTimeoutSec))
        return Status::IOError("survivor compaction drain timeout");
    }
    if (!ConfirmComputeFailure({request.dead_node_id(), request.dead_boot_inc(),
                                request.takeover_epoch()},
                               true))
      return Status::Aborted("conflicting old main");
    s = FenceReplicaMemSource(request.dead_node_id(), request.dead_boot_inc());
    if (!s.ok()) return s;
    std::lock_guard prepare(writer_prepare_mu_);
    MutexLock lock(&mutex_);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    writer_attempt_waiting_.store(true);
    auto done = gsl::finally([&] { writer_attempt_waiting_.store(false); });
    for (;;) {
      bool writing = false;
      for (auto& context : writer_resources_) {
        if (!context) continue;
        MutexLock admission(&context->admission_mu);
        writing |= HasWriterAttemptInFlight(context->queue);
      }
      if (!writing && !in_flight_imm_flushes_ && !active_edit_appliers_ &&
          !in_flight_preallocs_)
        break;
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) return Status::IOError("survivor drain timeout");
      writer_attempt_cv_.WaitUntil(
          std::min(deadline, now + std::chrono::milliseconds(20)));
    }
    {
      std::unique_lock send(replica_send_mu_);
      if (!replica_send_cv_.wait_until(send, deadline, [&] {
            return replica_pending_.empty() && !replica_inflight_;
          }))
        return Status::IOError("survivor replication drain timeout");
    }
    main_authority_ = authority;
    reply->set_storage_epoch(storage_failover_epoch_.load());
    for (const auto& [id, record] : retained_publish_records_)
      *reply->add_retained_windows() = record;
    return Status::OK();
  }

  CancelWriterGenerationArg cancel;
  PublishWriterGenerationArg publish;
  {
    MutexLock lock(&mutex_);
    if (!wait_main_.waiting.load() || main_authority_ != authority)
      return Status::Aborted("survivor not frozen");
    if (writer_resources_[1] &&
        prepared_writer_generation_ > writer_context_->generation) {
      const auto& decisions = request.committed_windows();
      const auto decision =
          std::find_if(decisions.begin(), decisions.end(),
                       [id = prepared_writer_generation_](const auto& record) {
                         return record.window_id() == id;
                       });
      if (decision == decisions.end()) {
        cancel.set_target_generation(prepared_writer_generation_);
        *cancel.mutable_target() = *writer_resources_[1]->shard;
      } else {
        *publish.mutable_window_record() = *decision;
        publish.set_global_cutoff(decision->global_cutoff());
        auto* cutoff = publish.mutable_cutoff();
        cutoff->set_target_generation(prepared_writer_generation_);
        cutoff->set_old_generation(writer_context_->generation);
        cutoff->set_old_shard_epoch(writer_context_->shard->shard_epoch());
        *cutoff->mutable_target() = *writer_resources_[1]->shard;
      }
    }
  }
  if (publish.has_window_record()) {
    s = PublishWriterGeneration(publish, true);
    if (!s.ok()) return s;
  }
  if (cancel.target_generation()) {
    s = CancelPreparedWriterGeneration(cancel);
    if (!s.ok()) return s;
  }
  s = InstallTakeoverVersion(request, authority);
  if (!s.ok()) return s;
  {
    MutexLock lock(&mutex_);
    const auto current = CurrentWriterContext();
    if (current->shard &&
        (current == writer_context_ ||
         (writer_context_->sealed_for_generation == current->generation &&
          writer_context_->FlushDrained() &&
          !writer_context_->awaiting_flush_file))) {
      reply->set_covered_shard_epoch(current->shard->shard_epoch());
    }
  }
  reply->set_applied_edit_id(ordered_stream_->AppliedWatermark());
  reply->set_copy_watermark(request.takeover_version().copy_latest_edit_id());
  return Status::OK();
}

Status DBImpl::InstallTakeoverVersion(const CollectProtectedBlocksArg& request,
                                      const MainAuthorityRecord& authority) {
  FileSetAndMeta snapshot;
  RecoverVersionReply2FileSetAndMeta(request.takeover_version(), &snapshot);
  if (snapshot.authority_epoch != authority.authority_epoch ||
      snapshot.main_node_id != authority.main_node_id ||
      snapshot.fileset.size() != config::kNumLevels ||
      !snapshot.latest_edit_id ||
      request.takeover_topology().config_epoch() !=
          authority.replica_config_epoch + 1)
    return Status::Corruption("invalid takeover version");
  const auto& endpoint = authority.main_rpc_endpoint;
  const auto colon = endpoint.find(':');
  if (colon == std::string::npos)
    return Status::Corruption("invalid main endpoint");
  auto* replacement =
      grpc_client_cache.ReconnectClientHighParallel(endpoint).get();
  auto* credit = grpc_client_cache.ReconnectClientLowParallel(endpoint).get();
  const auto connect_deadline =
      std::chrono::system_clock::now() + std::chrono::seconds(15);
  if (!replacement->EnsureConnected(connect_deadline) ||
      !credit->EnsureConnected(connect_deadline)) {
    return Status::IOError("cannot connect to takeover main", endpoint);
  }
  StopBgCheckThread();
#ifdef REPLICA_MEM
  StopReplicaSender();
#endif
  if (credit_rpc_) {
    credit_rpc_->TryCancel();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!credit_rpc_->IsDone()) {
      if (std::chrono::steady_clock::now() >= deadline)
        return Status::IOError("old credit call did not drain");
      std::this_thread::yield();
    }
    credit_rpc_.reset();
  }
  {
    std::lock_guard gate(install_gate_);
    MutexLock lock(&mutex_);
    if (!wait_main_.waiting || active_edit_appliers_ || !ordered_stream_ ||
        ordered_stream_->Epoch() >= snapshot.authority_epoch)
      return Status::Aborted("takeover install is not fenced");
    NotifyOrderedReportWaiters(ordered_stream_->AppliedWatermark(), true);
    std::lock_guard reports(ordered_report_waiters_mu_);
    LazyAppendLogArg* queued;
    while (ordered_pending_apply_queue_.pop(queued)) {
      --pending_edit_count_;
      delete queued->edit;
      delete queued;
    }
    for (auto& [id, parked] : deferred_ordered_) {
      delete parked->edit;
      delete parked;
    }
    deferred_ordered_.clear();
    reservation_table_->ReleaseAll();
    NotifyProtectionDrainLocked();
    auto install =
        ordered_stream_->InstallComputeSnapshot(*versions_, snapshot);
    if (!install.ok()) return install;
    {
      std::lock_guard pins(pin_release_mu_);
      pin_release_queue_.clear();
      grpc_to_db_manager_node = replacement;
    }
    for (auto& context : writer_resources_) {
      if (!context || !context->HasImm()) continue;
      const uint64_t seq = context->FrontImm()->ReplicaSeq();
      const auto found = request.installed_flushes().find(seq);
      if (found == request.installed_flushes().end()) continue;
      const uint64_t number = found->second;
      if (!wait_main_.SettleInstalledFlush(*context, seq, number,
                                           pending_outputs_))
        return Status::Aborted("installed flush still active");
      RetireReplicaMemBinding(seq);
      NoteConsumedFlushLocked(seq);
    }
    for (auto& context : writer_resources_) {
      if (context && wait_main_.flushes.contains(context->awaiting_flush_file))
        context->awaiting_flush_file = 0;
    }
    if (!wait_main_.flushes.empty()) {
      std::set<uint64_t> protected_files;
      versions_->AddLiveFiles(&protected_files);
      for (const auto& [seq, number] : request.installed_flushes()) {
        protected_files.insert(number);
      }
      std::map<int, Env*> slots;
      slots.emplace(source_copy_, slot_envs_.at(source_copy_).get());
      const auto owners = SnapshotSlotOwners();
      for (const auto& peer : *owners)
        slots.emplace(peer.slot, slot_envs_.at(peer.slot).get());
      auto status = wait_main_.DiscardUninstalledFlushes(
          *table_cache_, slots, protected_files, mutex_, pending_outputs_);
      if (!status.ok()) return status;
    }
    InstallSuperVersionLocked(versions_->current());
    file_number_cache_ = {};
    credit_grpc_client_.store(credit, std::memory_order_release);
    for (auto& node : all_nodes) {
      if (node.physical_node_id != request.dead_node_id()) continue;
      node.physical_node_id = authority.main_node_id;
      node.grpc_client_to_db_node = replacement;
    }
    for (size_t i = 0; i < peer_compute_ids_.size(); ++i) {
      if (peer_compute_ids_[i] != request.dead_node_id()) continue;
      peer_compute_ids_[i] = authority.main_node_id;
      grpc_to_peer_compute_[i] = replacement;
    }
    published_main_node_id_ = authority.main_node_id;
    compute_node_ids_.front() = authority.main_node_id;
    authority_epoch_.store(snapshot.authority_epoch);
  }
  {
    std::lock_guard topology(topology_mu_);
    for (auto& peer : compute_nodes_) {
      if (peer.node_id != request.dead_node_id()) continue;
      peer.node_id = authority.main_node_id;
      peer.ip = endpoint.substr(0, colon);
      peer.client = replacement;
    }
  }
  {
    std::unique_lock routing(change_range_mutex);
    auto map = std::make_shared<ActiveRangeMap>(*SnapshotActiveRangeMap());
    for (auto& entry : map->entries) {
      if (entry.physical_node_id == request.dead_node_id()) {
        entry.physical_node_id = authority.main_node_id;
        entry.boot_inc = authority.main_boot_inc;
        entry.rpc_endpoint = endpoint;
      }
      std::erase_if(entry.handoff_sources, [&](const auto& source) {
        return source.source_node_id == request.dead_node_id();
      });
    }
    if (request.takeover_routing().membership_epoch() !=
            request.takeover_topology().membership_epoch() ||
        !map->Reconcile(request.takeover_routing()))
      return Status::Corruption("invalid survivor routing");
    PublishActiveRangeMap(std::move(map));
  }
  auto status = UpdateReplicaTopologyLocal(request.takeover_topology());
  if (!status.ok()) return status;
  for (const auto& peer : *SnapshotSlotOwners()) {
    if (peer.owner_node_id != LocalProcessIdentity().physical_node_id) continue;
    auto slot = GetReplicaSlotOwner(peer.slot);
    if (!slot || slot->owner_epoch() != peer.owner_epoch)
      return Status::Corruption("missing frozen replica owner");
    status = slot->Resync(snapshot, authority.current_primary_slot);
    if (!status.ok()) return status;
  }
#ifdef REPLICA_MEM
  StartReplicaSender();
#endif
  StartBgCheckThread();
  const auto meta = snapshot.gc_meta;
  auto gc = GetOrCreateGcSlot(meta.pool_incarnation, meta.slot_id);
  if (!gc) return Status::IOError("missing survivor GC slot");
  uint64_t floor;
  {
    MutexLock lock(&mutex_);
    floor = versions_->MinLiveVersionGcSeqLocked(meta.pool_incarnation,
                                                 meta.slot_id);
  }
  const auto self = LocalProcessIdentity();
  return gc->AdmitOrRegisterHolder(VersionBlockGcSlot::ComputeHolderName(
                                       self.physical_node_id, self.boot_inc),
                                   floor);
}

void DBImpl::TakeoverFilePins::Collect(VersionSet& versions,
                                       std::set<uint64_t> pending,
                                       CollectProtectedBlocksReply* reply) {
  versions.AddLiveFilesExcludingLocked({versions.current()}, &pending);
  reply->mutable_retained_primary_files()->Assign(pending.begin(),
                                                  pending.end());
}

void DBImpl::HandleCollectProtectedBlocks(
    const CollectProtectedBlocksArg& request,
    CollectProtectedBlocksReply* reply) {
  if (request.takeover_epoch() && !request.failure_op_id()) {
    std::lock_guard control(replica_control_mu_);
    const auto status = FreezeForTakeover(request, reply);
    if (!status.ok()) reply->set_error(status.ToString());
    return;
  }
  const ProcessIdentity dead{request.dead_node_id(), request.dead_boot_inc()};
  {
    std::lock_guard lock(executor_outputs_mu_);
    const auto entry = confirmed_compute_failures_.find(dead.physical_node_id);
    if (entry == confirmed_compute_failures_.end() ||
        entry->second.dead_boot_inc != dead.boot_inc ||
        (request.takeover_epoch() &&
         request.takeover_epoch() != CurrentAuthorityEpoch()) ||
        entry->second.failure_op_id != request.failure_op_id()) {
      reply->set_error("invalid compute failure operation");
      return;
    }
  }
  // A fenced takeover with a confirmed failure only refreshes metadata pins.
  if (!request.takeover_epoch() || !request.fence_only()) {
    const auto status =
        FenceReplicaMemSource(dead.physical_node_id, dead.boot_inc);
    if (!status.ok()) {
      reply->set_error(status.ToString());
      return;
    }
  }
  if (request.takeover_epoch() && request.fence_only() && type == kClient) {
    MutexLock lock(&mutex_);
    TakeoverFilePins::Collect(*versions_, pending_outputs_, reply);
  }
  if (request.fence_only()) {
    if (!request.takeover_epoch()) {
      for (const auto& peer : *SnapshotSlotOwners()) {
        if (peer.owner_node_id != LocalProcessIdentity().physical_node_id)
          continue;
        auto owner = GetReplicaSlotOwner(peer.slot);
        if (owner && owner->owner_epoch() == peer.owner_epoch)
          owner->RetryFailedExecutor(dead.physical_node_id);
      }
    }
    return;
  }

#ifdef REPLICA_MEM
  const auto source =
      request.takeover_epoch()
          ? compute_node_ids_.begin()
          : std::find(compute_node_ids_.begin(), compute_node_ids_.end(),
                      dead.physical_node_id);
  if (source != compute_node_ids_.end() &&
      tmp_mem_in_copy_node_lock != nullptr) {
    const size_t start =
        (source - compute_node_ids_.begin()) * mem_replica_slot_stride_;
    for (int slot = 0; slot < mem_replica_slot_stride_; ++slot) {
      pthread_spin_lock(&tmp_mem_in_copy_node_lock[start + slot]);
      tmp_mem_in_copy_node[start + slot].erase(dead.boot_inc);
      pthread_spin_unlock(&tmp_mem_in_copy_node_lock[start + slot]);
    }
  }
#endif
  for (const auto& [slot, state] : slot_copy_state_) {
    if (!WaitForSlotCompactionIdle(slot,
                                   kAddReplicaSubcompactionQuiesceTimeoutSec)) {
      reply->set_error("compaction outputs are still active");
      return;
    }
  }

  std::map<int, std::set<uint64_t>> blocks;
  std::set<uint64_t> retained;
  const auto collected = CollectLocalProtectedBlocks(
      &blocks, request.takeover_epoch() != 0, dead, &retained);
  reply->mutable_retained_primary_files()->Assign(retained.begin(),
                                                  retained.end());
  if (!collected.ok()) {
    reply->set_error(collected.ToString());
    return;
  }
  for (const auto& [slot, offsets] : blocks) {
    auto* entry = reply->add_slots();
    entry->set_slot(slot);
    entry->mutable_blocks()->Assign(offsets.begin(), offsets.end());
  }
}

Status DBImpl::QuerySurvivingCompute(
    const CollectProtectedBlocksArg& arg,
    std::vector<CollectProtectedBlocksReply>* replies) {
  const uint32_t self = LocalProcessIdentity().physical_node_id;
  std::vector<std::future<CollectProtectedBlocksReply>> calls;
  for (const auto& peer : compute_nodes_) {
    if (peer.node_id == self || !IsComputeNodeExplicitlyLive(peer.node_id))
      continue;
    calls.push_back(std::async(std::launch::async, [&, client = peer.client] {
      CollectProtectedBlocksReply reply;
      std::string error;
      if (!FailoverSyncCall(
              client, &XzxzServiceTest::Stub::CollectProtectedBlocks, arg,
              &reply, &error,
              std::chrono::seconds(
                  arg.fence_only() && arg.takeover_epoch() ? 3 : 120))) {
        reply.set_error(error.empty() ? "protected block RPC failed" : error);
      }
      return reply;
    }));
  }
  HandleCollectProtectedBlocks(arg, &replies->emplace_back());
  for (auto& call : calls) replies->push_back(call.get());
  for (const auto& reply : *replies) {
    if (!reply.error().empty()) return Status::IOError(reply.error());
  }
  return Status::OK();
}

Status DBImpl::SettleUninstalledSsts(
    const TableCache& tables, const std::map<int, Env*>& slots,
    const std::vector<FileNumberRange>& leases,
    const std::set<uint64_t>& retained,
    const std::map<int, std::set<uint64_t>>& protected_blocks,
    IsolatedGrants& isolated, bool takeover,
    const std::function<bool()>& storage_current) {
  for (auto& [slot, grants] : isolated) {
    const auto found = protected_blocks.find(slot);
    if (found != protected_blocks.end()) {
      std::vector<uint64_t> unused;
      std::set_difference(grants.second.begin(), grants.second.end(),
                          found->second.begin(), found->second.end(),
                          std::back_inserter(unused));
      grants.second.swap(unused);
    }
  }
  if (!takeover && leases.empty()) return Status::OK();
  const auto leased = [&](uint64_t number) {
    return std::ranges::any_of(leases, [number](const auto& range) {
      return range.start <= number && number < range.limit;
    });
  };
  std::map<uint64_t, std::vector<int>> candidates;
  for (const auto& [slot, env] : slots) {
    std::vector<std::string> names;
    auto status = env->GetChildren(tables.dbname_, &names);
    if (!status.ok()) return status;
    for (const auto& name : names) {
      uint64_t number;
      FileType kind;
      if (!ParseFileName(name, &number, &kind) || kind != kTableFile ||
          !number || retained.contains(number) ||
          (!takeover && !leased(number)))
        continue;
      if (name != TableFileNameEasy(tables.dbname_, number))
        return Status::Corruption("invalid published SST basename", name);
      candidates[number].push_back(slot);
    }
  }
  for (const auto& [number, copies] : candidates) {
    bool owned = leased(number);
    for (int slot : copies) {
      Env* env = slots.at(slot);
      Options options = tables.options_;
      options.which_copy = slot;
      options.spdk_env = env;
      options.paranoid_checks = true;
      TableCache cache(tables.dbname_, options, 1, nullptr);
      std::vector<uint64_t> offsets;
      auto status = CollectFileDataBlockOffsets(
          &cache, number, 0, slot, env->GetDataBlockCount(slot), &offsets);
      if (!status.ok()) return status;
      if (offsets.empty())
        return Status::Corruption("empty uninstalled SST index");
      const auto& unused = isolated.at(slot).second;
      if (!owned) {
        owned = std::ranges::any_of(offsets, [&](uint64_t offset) {
          return std::binary_search(unused.begin(), unused.end(), offset);
        });
      }
    }
    if (!owned) continue;
    const auto name = TableFileName(tables.dbname_, number);
    for (int slot : copies) {
      if (!storage_current())
        return Status::Aborted("storage changed during SST settlement");
      auto status = slots.at(slot)->RemoveFile(name);
      if (!status.ok() && !status.IsNotFound()) return status;
    }
  }
  return Status::OK();
}

Status DBImpl::ReclaimDeadComputeUnusedBlocks(uint32_t dead_node_id,
                                              uint64_t boot, bool takeover) {
  std::unique_lock<std::mutex> primary_gc_lock(gc_reclaim_mu_, std::defer_lock);
  if (!takeover) primary_gc_lock.lock();
  const ProcessIdentity dead{dead_node_id, boot};
  const uint64_t storage_epoch =
      storage_failover_epoch_.load(std::memory_order_acquire);
  constexpr int kMaxAttempts = 3;
  for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
    IsolatedGrants isolated;
    for (const auto& [slot, env] : slot_envs_) {
      const uint64_t pool = spdk_env_->GetPoolIncarnation(slot);
      auto& [incarnation, candidates] = isolated[slot];
      incarnation = pool;
      const auto status =
          spdk_env_->IsolateDeadProcessGrants(slot, pool, dead, &candidates);
      if (!status.ok()) return status;
    }

    CollectProtectedBlocksArg arg;
    arg.set_dead_node_id(dead_node_id);
    arg.set_dead_boot_inc(boot);
    if (takeover) arg.set_takeover_epoch(CurrentAuthorityEpoch());
    uint64_t recovery_edit_id;
    std::vector<FileNumberRange> leases;
    {
      std::lock_guard lock(executor_outputs_mu_);
      const auto& failure = confirmed_compute_failures_.at(dead_node_id);
      arg.set_failure_op_id(failure.failure_op_id);
      recovery_edit_id = failure.recovery_edit_id;
      leases = failure.revoked_leases;
    }
    int primary_slot;
    std::map<int, std::set<uint64_t>> pending_l0;
    {
      std::unique_lock lock(*static_cast<std::mutex*>(mutex_.GetMutex()));
      if (!commit_window_cv_.wait_for(lock, std::chrono::seconds(60), [&] {
            return GetMinAckedWatermarkLocked() >= recovery_edit_id;
          })) {
        return Status::IOError(
            "surviving writers have not applied recovery edits");
      }
      primary_slot = options_.which_copy;
      if (!takeover) {
        for (const auto& [key, completion] :
             versions_->SourceTableCompletions()) {
          if (key.source_node_id != dead_node_id || key.source_boot_inc != boot)
            continue;
          for (auto [slot, state] : completion.slot_obligations) {
            if (state == SlotAddL0ObligationState::kPending)
              pending_l0[slot].insert(completion.output_file_number);
          }
        }
      }
    }
    std::vector<CollectProtectedBlocksReply> replies;
    auto status = QuerySurvivingCompute(arg, &replies);
    if (!status.ok()) return status;

    if (takeover) {
      MutexLock lock(&mutex_);
      takeover_file_pins_.request = arg;
      takeover_file_pins_.request.set_fence_only(true);
      takeover_file_pins_.Update(replies, true);
    }
    std::map<int, std::set<uint64_t>> protected_blocks;
    std::set<uint64_t> retained;
    for (const auto& reply : replies) {
      retained.insert(reply.retained_primary_files().begin(),
                      reply.retained_primary_files().end());
      for (const auto& entry : reply.slots()) {
        auto& blocks = protected_blocks[entry.slot()];
        blocks.insert(entry.blocks().begin(), entry.blocks().end());
      }
    }
    for (const auto& [slot, files] : pending_l0) {
      retained.insert(files.begin(), files.end());
      for (uint64_t number : files) {
        std::vector<uint64_t> offsets;
        status = CollectFileDataBlockOffsets(table_cache_, number, 0, slot,
                                             spdk_env_->GetDataBlockCount(slot),
                                             &offsets);
        if (status.IsNotFound()) continue;
        if (!status.ok()) return status;
        protected_blocks[slot].insert(offsets.begin(), offsets.end());
      }
    }
    for (auto& [slot, grants] : isolated) {
      auto& [pool, candidates] = grants;
      if (candidates.empty()) continue;
      // Without replica GC metadata we cannot exclude staged blocks safely.
      if (slot != primary_slot && (!pool || !GetOrCreateGcSlot(pool, slot))) {
        candidates.clear();
        continue;
      }
      status = CollectPendingGcBlocks(slot, pool, &protected_blocks[slot]);
      if (!status.ok()) return status;
    }
    std::map<int, Env*> slots{
        {primary_slot, slot_envs_.at(primary_slot).get()}};
    const auto owners = SnapshotSlotOwners();
    for (const auto& peer : *owners)
      slots.emplace(peer.slot, slot_envs_.at(peer.slot).get());
    std::map<int, uint64_t> generations;
    try {
      for (const auto& [slot, env] : slots)
        generations[slot] = env->GetStorageSlotGeneration(slot);
    } catch (const std::exception& error) {
      return Status::IOError("SST settlement storage generation", error.what());
    }
    const auto storage_current = [&] {
      if (storage_failover_frozen_.load(std::memory_order_acquire) !=
              takeover ||
          storage_epoch !=
              storage_failover_epoch_.load(std::memory_order_acquire))
        return false;
      for (const auto& [slot, env] : slots) {
        if (env->GetPoolIncarnation(slot) != isolated.at(slot).first ||
            SlotRebindGeneration(slot) != generations.at(slot))
          return false;
      }
      return true;
    };
    if (!storage_current())
      return Status::Aborted("storage changed during dead block collection");
    status = SettleUninstalledSsts(*table_cache_, slots, leases, retained,
                                   protected_blocks, isolated, takeover,
                                   storage_current);
    if (!status.ok()) return status;
    if (!storage_current())
      return Status::Aborted("storage changed during dead block collection");

    bool retry_gc_race = false;
    for (const auto& entry : isolated) {
      const auto& [pool, unused] = entry.second;
      if (unused.empty()) continue;
      status =
          spdk_env_->ReclaimDeadProcessBlocks(entry.first, pool, dead, unused);
      if (status.IsAborted() && attempt + 1 < kMaxAttempts &&
          storage_failover_frozen_.load(std::memory_order_acquire) ==
              takeover &&
          storage_epoch ==
              storage_failover_epoch_.load(std::memory_order_acquire)) {
        retry_gc_race = true;
        break;
      }
      if (!status.ok()) return status;
    }
    if (!retry_gc_race) return Status::OK();
  }
  return Status::Aborted("dead process block reclamation raced with GC");
}

void DBImpl::EnterWaitMain(uint64_t expected_epoch) {
  MutexLock lock(&mutex_);
  EnterWaitMainLocked(expected_epoch);
}

void DBImpl::EnterWaitMainLocked(uint64_t expected_epoch) {
  mutex_.AssertHeld();
  if (expected_epoch != 0 &&
      expected_epoch != authority_epoch_.load(std::memory_order_acquire)) {
    return;
  }
  if (wait_main_.waiting.load(std::memory_order_relaxed)) return;
  {
    std::lock_guard lock(storage_failover_transition_mu_);
    wait_main_.Enter(storage_failover_frozen_);
  }
  DiscardDagPreheatSlotLocked();
  if (grpc_to_db_manager_node) grpc_to_db_manager_node->CancelActiveCalls();
  if (auto* credit = credit_grpc_client_.load(std::memory_order_acquire)) {
    credit->CancelActiveCalls();
  }
  for (const auto& context : writer_resources_) {
    if (!context) continue;
    MutexLock admission(&context->admission_mu);
    context->admission_cv.SignalAll();
    context->dispatch_cv.SignalAll();
  }
  writer_attempt_cv_.SignalAll();
  storage_failover_cv_.SignalAll();
  background_work_finished_signal_.SignalAll();
  commit_window_cv_.notify_all();
  WakeSnapshotWatchersLocked();
}

void DBImpl::SetStorageFrozenLocal(bool frozen, uint64_t epoch,
                                   bool wake_waiters, int fail_io_slot,
                                   int freeze_copy_index) {
  thread_safe_print::FaTs(
      "set_frozen_enter", " frozen=", frozen ? 1 : 0, " epoch=", epoch,
      " wake=", wake_waiters ? 1 : 0, " fail_slot=", fail_io_slot,
      " freeze_copy=", freeze_copy_index, " type=", static_cast<int>(type));
  // Fail XzDK Wait before storing frozen: DoSubCompaction seeing frozen
  // deletes iterators, Unregister then Wait, and FailXzdkIoWaits misses
  // them. Abort file-env retries and store frozen without mutex_ so a
  // secondary holding mutex_ in the 300s CreateFile retry cannot stall
  // freeze / unfreeze.
  uint64_t transition_epoch = epoch;
  if (frozen) {
    ArmFgStallProbes();
    {
      std::lock_guard<std::mutex> transition_lock(
          storage_failover_transition_mu_);
      deferred_failover_unfreeze_.store(false, std::memory_order_release);
      if (epoch == 0) {
        transition_epoch =
            storage_failover_epoch_.fetch_add(1, std::memory_order_relaxed) + 1;
      } else {
        storage_failover_epoch_.store(epoch, std::memory_order_relaxed);
      }
      if (spdk_env_ != nullptr) {
        spdk_env_->AbortFileEnvRetries(true);
      }
    }
    {
      MutexLock l(&mutex_);
      writer_attempt_cv_.SignalAll();
    }
  } else {
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    if (storage_failover_epoch_.load(std::memory_order_relaxed) != epoch) {
      return;
    }
    if (spdk_env_ != nullptr) {
      spdk_env_->AbortFileEnvRetries(false);
    }
  }
  if (frozen && fail_io_slot >= 0 && spdk_env_ != nullptr) {
    thread_safe_print::ThreadSafePrintLine("storage_failover fail_io slot=",
                                           fail_io_slot);
    // Fail XzDK and abort file-env retries, then store frozen. Do not join
    // NVMe DISABLE: it can take seconds of RDMA CM wait and is not needed
    // to stop Insert. Apply / rebind join the same in-flight disable.
    spdk_env_->FailSlotIoWithoutDetach(static_cast<uint64_t>(fail_io_slot),
                                       false);
  }
  if (frozen) {
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    if (storage_failover_epoch_.load(std::memory_order_relaxed) !=
        transition_epoch) {
      return;
    }
    storage_failover_frozen_.store(true, std::memory_order_seq_cst);
    storage_failover_freeze_copy_index_.store(freeze_copy_index,
                                              std::memory_order_release);
#ifdef REPLICA_MEM
    {
      std::lock_guard<std::mutex> lg(replica_send_mu_);
    }
    replica_send_cv_.notify_all();
#endif
    thread_safe_print::FaTs("set_frozen_stored",
                            " type=", static_cast<int>(type));
  }
  if (wake_waiters) {
    ReplicaGcHolds cancelled_holds;
    auto release_holds = gsl::finally(
        [&] { ReleaseReplicaGcHolds(std::move(cancelled_holds)); });
    MutexLock l(&mutex_);
    std::unique_lock<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    if (wait_main_.waiting.load(std::memory_order_relaxed)) return;
    if (!frozen && storage_failover_epoch_.load(std::memory_order_relaxed) !=
                       transition_epoch) {
      return;
    }
    const bool finishing_failover =
        !frozen &&
        deferred_failover_unfreeze_.exchange(false, std::memory_order_acq_rel);
    int unfreeze_l0 = 0;
    bool arm_ha_l0 = false;
    if (frozen) {
      not_compact_mode.store(true);
      InvalidateFlushTokensLocked();
      XzGrpcRequestCancel();
      {
        for (const auto& writer : writer_resources_) {
          if (!writer) continue;
          MutexLock admission(&writer->admission_mu);
          if (!writer->queue.empty()) {
            auto expected = WriterAttemptState::kWalInFlight;
            writer->queue.front().writer->attempt_state.compare_exchange_strong(
                expected, WriterAttemptState::kAbandonedWal,
                std::memory_order_seq_cst, std::memory_order_seq_cst);
          }
          writer->admission_cv.SignalAll();
          writer->dispatch_cv.SignalAll();
        }
      }
      auto waits = rpc_objects_.TakeAll(RpcObjectKind::kCopySync);
      for (void* p : waits) {
        auto* wait = static_cast<CopySyncWait*>(p);
        if (wait->version != nullptr) {
          wait->version->Unref();
        }
        for (auto& hold : wait->gc_holds) {
          cancelled_holds.push_back(std::move(hold));
        }
        if (wait->extra_done != nullptr) wait->extra_done->FailNotify();
        delete wait;
      }
      active_copy_sync_ = {};
      copy_sync_awaiting_ack_.store(false, std::memory_order_relaxed);
      DropQueuedCopySyncBatches();
      copy_sync_staged_.store(false, std::memory_order_relaxed);
      new_files_unitl_last_sync.clear();
      deleted_files_until_last_sync.clear();
      ha_failover_scale_.Reset();
      sync_signal.Notify();
    } else {
      storage_failover_freeze_copy_index_.store(-1, std::memory_order_release);
      not_compact_mode.store(false);
      XzGrpcClearCancel();
      sync_signal.Notify();
      ArmPostUnfreezeWriteProbes();
      unfreeze_l0 = versions_->NumLevelFiles(0);
      arm_ha_l0 = unfreeze_l0 >= config::L0CompactionTrigger();
      ha_l0_compaction_drain_.store(arm_ha_l0, std::memory_order_release);
      RestoreHandoffPinsLocked();
      storage_failover_frozen_.store(false, std::memory_order_release);
      NotifyGcFloorReporter();
    }
    if (frozen) {
      ++storage_freeze_transition_id_;
      DiscardDagPreheatSlotLocked();
      InvalidateWalRetentionPinsLocked();
      WakeSnapshotWatchersLocked();
      commit_window_cv_.notify_all();
    }
    writer_attempt_cv_.SignalAll();
    storage_failover_cv_.SignalAll();
    background_work_finished_signal_.SignalAll();
    transition_lock.unlock();
    if (finishing_failover) {
      thread_safe_print::FaTs("apply_unfreeze_signaled", " l0=", unfreeze_l0,
                              " type=", static_cast<int>(type),
                              " waits=", spdk_env::CountXzdkIoWaits());
      if (!arm_ha_l0) {
        thread_safe_print::FaTs("l0_drain_cleared", " l0=", unfreeze_l0,
                                " type=", static_cast<int>(type));
      }
      spdk_env::DumpFaCqErrSummary("apply_unfreeze");
      g_fa_msc_unfreeze.store(true, std::memory_order_relaxed);
      g_fa_bg_unfreeze.store(true, std::memory_order_relaxed);
      g_fa_makeroom_l0.store(true, std::memory_order_relaxed);
      g_fa_copy_sync_run.store(true, std::memory_order_relaxed);
    }
    if (!frozen) {
      MaybeScheduleCompaction();
    }
    thread_safe_print::FaTs("set_frozen_wake_done", " frozen=", frozen ? 1 : 0,
                            " type=", static_cast<int>(type));
  } else if (!frozen) {
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    if (storage_failover_epoch_.load(std::memory_order_relaxed) != epoch) {
      return;
    }
    storage_failover_freeze_copy_index_.store(-1, std::memory_order_release);
    ArmPostUnfreezeWriteProbes();
    storage_failover_frozen_.store(
        wait_main_.waiting.load(std::memory_order_relaxed),
        std::memory_order_release);
    NotifyGcFloorReporter();
    thread_safe_print::FaTs("set_frozen_nowake_unfreeze",
                            " type=", static_cast<int>(type));
  } else {
    MutexLock l(&mutex_);
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    if (wait_main_.waiting.load(std::memory_order_relaxed)) return;
    InvalidateFlushTokensLocked();
    ++storage_freeze_transition_id_;
    DiscardDagPreheatSlotLocked();
    InvalidateWalRetentionPinsLocked();
    WakeSnapshotWatchersLocked();
    background_work_finished_signal_.SignalAll();
    commit_window_cv_.notify_all();
  }
  if (type == kMain && frozen) {
    MutexLock lock(&mutex_);
    while (active_edit_appliers_ != 0) background_work_finished_signal_.Wait();
  }
}

void DBImpl::WaitIfStorageFrozen() {
  if (GSL_UNLIKELY(storage_failover_frozen_.load(std::memory_order_relaxed))) {
    NoteFgInsertBlocked("wait", "wait_frozen_enter", static_cast<int>(type));
    MutexLock l(&mutex_);
    while (storage_failover_frozen_.load(std::memory_order_acquire) &&
           !shutting_down_.load(std::memory_order_acquire)) {
      storage_failover_cv_.Wait();
    }
    if (g_fa_first_unfreeze_write.exchange(false, std::memory_order_relaxed)) {
      thread_safe_print::FaTs("first_write_after_unfreeze",
                              " type=", static_cast<int>(type));
    }
  }
}

bool DBImpl::BroadcastStorageFrozen(bool frozen, uint64_t epoch,
                                    int fail_io_slot, bool include_clients,
                                    int freeze_copy_index) {
  std::set<uint32_t> dead;
  {
    std::lock_guard<std::mutex> lock(topology_mu_);
    dead = dead_replica_compute_nodes_;
  }
  const auto owners = SnapshotSlotOwners();
  thread_safe_print::FaTs("broadcast_frozen_enter", " frozen=", frozen ? 1 : 0,
                          " include_clients=", include_clients ? 1 : 0,
                          " freeze_copy=", freeze_copy_index,
                          " type=", static_cast<int>(type));
  SetStorageFrozenArg arg;
  arg.set_frozen(frozen);
  arg.set_epoch(epoch);
  arg.set_fail_io_slot(fail_io_slot);
  arg.set_freeze_copy_index(freeze_copy_index);
  std::atomic<bool> ok{true};
  std::mutex err_mu;
  std::string err;
  auto call_one = [&](auto* client, const char* kind, int id, int slot,
                      uint64_t owner_epoch) {
    thread_safe_print::FaTs("freeze_peer_enter", " kind=", kind, " id=", id,
                            " frozen=", frozen ? 1 : 0);
    SetStorageFrozenArg peer_arg = arg;
    if (slot >= 0) {
      peer_arg.set_target_slot(slot);
      peer_arg.set_for_replica_slot(true);
      peer_arg.set_owner_epoch(owner_epoch);
    }
    SetStorageFrozenReply reply;
    std::string e;
    if (!FailoverSyncCall(client, &XzxzServiceTest::Stub::SetStorageFrozen,
                          peer_arg, &reply, &e) ||
        !reply.error().empty()) {
      ok.store(false, std::memory_order_relaxed);
      std::lock_guard<std::mutex> g(err_mu);
      err = reply.error().empty() ? e : reply.error();
    }
    thread_safe_print::FaTs("freeze_peer_done", " kind=", kind, " id=", id,
                            " frozen=", frozen ? 1 : 0);
  };
  RunFailoverFanout(0, [&](auto launch) {
    if (include_clients) {
      for (size_t i = 0; i < grpc_to_client_node.size(); ++i) {
        if (dead.contains(client_follower_node_ids_[i])) continue;
        auto* client = grpc_to_client_node[i];
        if (client == nullptr) {
          continue;
        }
        const int nid = i < client_follower_node_ids_.size()
                            ? static_cast<int>(client_follower_node_ids_[i])
                            : -1;
        launch(call_one, client, "client", nid, -1, uint64_t{0});
      }
    }
    for (const auto& peer : *owners) {
      if (peer.client == nullptr) {
        continue;
      }
      launch(call_one, peer.client, "slot", peer.slot, peer.slot,
             peer.owner_epoch);
    }
  });
  thread_safe_print::FaTs("broadcast_frozen_fanout_done",
                          " frozen=", frozen ? 1 : 0,
                          " type=", static_cast<int>(type));
  if (frozen && fail_io_slot >= 0 && spdk_env_ != nullptr) {
    spdk_env_->FailSlotIoOnFileEnv(static_cast<uint64_t>(fail_io_slot));
  }
  thread_safe_print::FaTs("broadcast_frozen_done", " frozen=", frozen ? 1 : 0,
                          " ok=", ok.load(std::memory_order_relaxed) ? 1 : 0,
                          " type=", static_cast<int>(type));
  if (!ok.load(std::memory_order_relaxed)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "BroadcastStorageFrozen failed", err);
    return false;
  }
  return true;
}

bool DBImpl::FillApplyStorageFailoverArg(ApplyStorageFailoverArg* arg) {
  const auto owners = SnapshotSlotOwners();
  const int dead_slot = options_.which_copy;
  const auto& config = my_config::g_xz_config;
  const auto& storage_names = config.GetStorageNodeNamesForEachCopy();
  const auto& storage_ips = config.GetStorageNodeIpMap();
  const int slot_count = static_cast<int>(storage_names.size());
  if (owners->empty()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "FillApplyStorageFailoverArg: no copy");
    return false;
  }
  std::vector<CopyRecoverScore> scores;
  std::vector<RecoverVersionReply> replies(owners->size());
  int promote = -1;
  int best_distance = slot_count;
  for (size_t i = 0; i < owners->size(); ++i) {
    const auto& peer = (*owners)[i];
    const int slot = peer.slot;
    auto* client = peer.client;
    if (slot < 0 || slot >= slot_count || slot == dead_slot ||
        client == nullptr || peer.owner_epoch == 0 ||
        storage_names[slot].empty() ||
        std::any_of(
            storage_names[slot].begin(), storage_names[slot].end(),
            [&](const auto& name) {
              const auto ip = storage_ips.find(name);
              return ip == storage_ips.end() ||
                     xz_rdma::XzSockWrapper::ServerUnreachable(ip->second);
            })) {
      continue;
    }
    RecoverVersionArg peer_arg;
    peer_arg.set_target_slot(slot);
    peer_arg.set_for_replica_slot(true);
    peer_arg.set_owner_epoch(peer.owner_epoch);
    std::string err;
    thread_safe_print::FaTs("recover_version_start",
                            " idx=", static_cast<int>(i),
                            " type=", static_cast<int>(type));
    if (!FailoverSyncCall(client, &XzxzServiceTest::Stub::RecoverVersion,
                          peer_arg, &replies[i], &err) ||
        replies[i].owner_epoch() != (*owners)[i].owner_epoch ||
        !replies[i].has_remote_version()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "FillApplyStorageFailoverArg RecoverVersion failed", i, err,
          replies[i].replica_mem_error());
      continue;
    }
    CopyRecoverScore score;
    score.index = static_cast<int>(i);
    score.file_count = CountRecoverVersionFiles(replies[i]);
    score.watermark = replies[i].copy_latest_edit_id();
    scores.push_back(score);
    const int distance = (slot - dead_slot + slot_count) % slot_count;
    if (distance < best_distance) {
      best_distance = distance;
      promote = score.index;
    }
    thread_safe_print::FaTs(
        "recover_version_done", " idx=", score.index,
        " files=", score.file_count,
        " l0=", CountRecoverVersionLevelFiles(replies[i], 0),
        " wm=", score.watermark, " type=", static_cast<int>(type));
  }
  auto release_pin = [&](int i) {
    if (!replies[i].has_remote_version()) return;
    UnrefRemoteVersionArg request;
    request.mutable_remote_version()->CopyFrom(replies[i].remote_version());
    UnrefRemoteVersionReply reply;
    std::string error;
    if (!FailoverSyncCall((*owners)[i].client,
                          &XzxzServiceTest::Stub::UnrefRemoteVersion, request,
                          &reply, &error)) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "storage failover recover snapshot release failed", i, error);
    }
  };
  if (promote < 0) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "FillApplyStorageFailoverArg: no live successor for dead slot",
        dead_slot);
    return false;
  }
  const int new_slot = (*owners)[promote].slot;
  arg->set_new_primary_slot(new_slot);
  arg->set_failover_epoch(
      storage_failover_epoch_.load(std::memory_order_relaxed));
  ReplicaMemHarvestMerger merger;
  const Status harvested = HarvestReplicaMem(&merger);
  for (const auto& score : scores) {
    if (!harvested.ok() || score.index != promote) release_pin(score.index);
  }
  if (!harvested.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "storage failover memory harvest failed", harvested.ToString());
    return false;
  }
  arg->set_promote_copy_index(promote);
  auto* fileset = arg->mutable_fileset();
  fileset->Swap(&replies[promote]);
  uint64_t max_order = 0;
  if (fileset->file_meta_data_list_list_size() > 0) {
    auto* level0 = fileset->mutable_file_meta_data_list_list(0);
    for (auto& file : *level0->mutable_file_meta_data_list()) {
      if (file.l0_run_id() == 0) file.set_l0_run_id(file.number());
      if (file.l0_order_min() == 0) file.set_l0_order_min(file.number());
      if (file.l0_order_max() == 0) file.set_l0_order_max(file.l0_order_min());
      max_order = std::max(max_order, file.l0_order_max());
    }
  }
  {
    MutexLock lock(&mutex_);
    versions_->NoteL0OrderUsed(max_order);
  }
  uint64_t harvested_max_seq = fileset->last_sequence();
  for (const auto& key : merger.RecoveryOrder()) {
    const auto& batches = merger.groups().at(key);
    const auto generation = merger.TableBinding(key).writer_generation;
    {
      MutexLock lock(&mutex_);
      if (ShouldDeferFlushInstallLocked(std::get<0>(key), generation)) continue;
    }
    const uint64_t last = merger.ContiguousPrefixEnd(key);
    if (last == 0) continue;
    auto* group = fileset->add_replica_mem_groups();
    group->set_source_node_id(std::get<0>(key));
    group->set_writer_generation(generation);
    auto* data = fileset->add_replica_mem_batches();
    for (const auto& [id, batch] : batches) {
      if (id > last) break;
      const Status seq_s = WriteBatchInternal::MaxSequenceConcatenated(
          batch.payload, &harvested_max_seq);
      if (!seq_s.ok()) {
        release_pin(promote);
        thread_safe_print::ThreadSafePrintLineToAllert(
            "storage failover invalid replica memory batch", seq_s.ToString());
        return false;
      }
      data->append(batch.payload);
    }
  }
  fileset->set_last_sequence(harvested_max_seq);
  const int richest = PickPreferredCopyIndex(scores);
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover promote_copy=", promote, " promote_slot=", new_slot,
      " richest=", richest, " files=", CountRecoverVersionFiles(arg->fileset()),
      " l0=", CountRecoverVersionLevelFiles(arg->fileset(), 0),
      " replica_mem_batches=", arg->fileset().replica_mem_batches_size());
  return true;
}

bool DBImpl::BroadcastApplyStorageFailover(const ApplyStorageFailoverArg& arg) {
  std::set<uint32_t> dead;
  {
    std::lock_guard<std::mutex> lock(topology_mu_);
    dead = dead_replica_compute_nodes_;
  }
  thread_safe_print::FaTs("broadcast_apply_enter",
                          " type=", static_cast<int>(type));
  std::atomic<bool> ok{true};
  std::mutex err_mu;
  std::string err;
  auto call_one = [&](auto* client, int idx, int nid) {
    thread_safe_print::FaTs("apply_peer_enter", " idx=", idx, " nid=", nid);
    ApplyStorageFailoverReply reply;
    std::string e;
    if (!FailoverSyncCall(client, &XzxzServiceTest::Stub::ApplyStorageFailover,
                          arg, &reply, &e) ||
        !reply.error().empty()) {
      ok.store(false, std::memory_order_relaxed);
      std::lock_guard<std::mutex> g(err_mu);
      err = reply.error().empty() ? e : reply.error();
      thread_safe_print::ThreadSafePrintLineToAllert(
          "BroadcastApplyStorageFailover failed", err);
      thread_safe_print::FaTs("apply_peer_failed", " idx=", idx, " nid=", nid);
      return;
    }
    const uint64_t covered = arg.fileset().latest_edit_id();
    if (!reply.has_previous_applied_edit_id() ||
        reply.previous_applied_edit_id() > covered) {
      ok.store(false, std::memory_order_relaxed);
      return;
    }
    std::vector<RpcObjectHandle> skipped;
    {
      MutexLock lock(&mutex_);
      // Older installed versions may still have readers. Only retire pins
      // for edits the snapshot skipped, including unsent outbox entries.
      for (auto it = remote_pins_.upper_bound(reply.previous_applied_edit_id());
           it != remote_pins_.end() && it->first <= covered; ++it) {
        const auto handle = LookupRemotePin(it->first, idx);
        if (!handle.empty()) skipped.push_back(handle);
      }
      follower_propagation_[idx].progress.Ack(covered, covered);
      UpdateFollowerPropagationLocked();
      WakePropagationLocked();
    }
    for (const auto& handle : skipped) UnrefPinnedVersion(handle);
    thread_safe_print::FaTs("apply_peer_done", " idx=", idx, " nid=", nid);
  };
  RunFailoverFanout(0, [&](auto launch) {
    for (size_t i = 0; i < grpc_to_client_node.size(); ++i) {
      if (dead.contains(client_follower_node_ids_[i])) continue;
      auto* client = grpc_to_client_node[i];
      if (client == nullptr) {
        continue;
      }
      const int nid = i < client_follower_node_ids_.size()
                          ? static_cast<int>(client_follower_node_ids_[i])
                          : -1;
      launch(call_one, client, static_cast<int>(i), nid);
    }
  });
  thread_safe_print::FaTs("broadcast_apply_done",
                          " type=", static_cast<int>(type),
                          " ok=", ok.load(std::memory_order_relaxed) ? 1 : 0);
  return ok.load(std::memory_order_relaxed);
}

bool DBImpl::ApplyStorageFailoverLocal(const ApplyStorageFailoverArg& arg,
                                       ApplyStorageFailoverReply* reply) {
  const auto owners = SnapshotSlotOwners();
  thread_safe_print::FaTs("apply_local_enter",
                          " type=", static_cast<int>(type));
  FileSetAndMeta meta;
  RecoverVersionReply2FileSetAndMeta(arg.fileset(), &meta);
  const int promote = arg.promote_copy_index();
  const int new_slot = arg.new_primary_slot();
  const int dead_slot = options_.which_copy;
  auto* promote_client =
      (promote >= 0 && static_cast<size_t>(promote) < owners->size())
          ? (*owners)[promote].client
          : nullptr;
  const int promote_slot =
      (promote >= 0 && static_cast<size_t>(promote) < owners->size())
          ? (*owners)[promote].slot
          : -1;
  const RpcObjectHandle pin = meta.remote_version;

  install_gate_.lock();
  mutex_.Lock();
  if (type == kMain) {
    if (!staged_edits_.empty()) {
      FinishManifestBatchLocked(
          Status::Aborted("storage failover replaced dead primary manifest"));
    }
    obsolete_manifest_needs_sync_ = false;
    pending_sync_gc_vts_.clear();
  }
  {
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    MutexLock admission(&writer_context_->admission_mu);
    if (wait_main_.waiting.load(std::memory_order_relaxed) ||
        !CanApplyFailover(
            writer_context_->sequence_initialized,
            storage_failover_frozen_.load(std::memory_order_acquire),
            storage_failover_epoch_.load(std::memory_order_relaxed),
            arg.failover_epoch())) {
      mutex_.Unlock();
      install_gate_.unlock();
      return false;
    }
  }
  writer_attempt_waiting_.store(true, std::memory_order_seq_cst);
  while (true) {
    writer_context_->admission_mu.Lock();
    const bool sequence_initialized = writer_context_->sequence_initialized;
    bool attempt_in_flight = HasWriterAttemptInFlight(writer_context_->queue);
    writer_context_->admission_mu.Unlock();
    if (const auto& next = writer_resources_[1]) {
      MutexLock admission(&next->admission_mu);
      attempt_in_flight |= HasWriterAttemptInFlight(next->queue);
    }
    if (wait_main_.waiting.load(std::memory_order_relaxed) ||
        !CanApplyFailover(
            sequence_initialized,
            storage_failover_frozen_.load(std::memory_order_acquire),
            storage_failover_epoch_.load(std::memory_order_relaxed),
            arg.failover_epoch())) {
      writer_attempt_waiting_.store(false, std::memory_order_release);
      writer_attempt_cv_.SignalAll();
      mutex_.Unlock();
      install_gate_.unlock();
      return false;
    }
    if (!attempt_in_flight) {
      break;
    }
    writer_attempt_cv_.Wait();
  }
  writer_attempt_waiting_.store(false, std::memory_order_release);
  std::unique_lock<std::mutex> install_transition_lock(
      storage_failover_transition_mu_);
  const auto active_writer = CurrentWriterContext();
  active_writer->admission_mu.Lock();
  if (!CanApplyFailover(
          active_writer->sequence_initialized,
          storage_failover_frozen_.load(std::memory_order_acquire),
          storage_failover_epoch_.load(std::memory_order_relaxed),
          arg.failover_epoch())) {
    active_writer->admission_mu.Unlock();
    writer_attempt_cv_.SignalAll();
    mutex_.Unlock();
    install_gate_.unlock();
    return false;
  }
  if (type == kClient &&
      (!ordered_stream_ || meta.authority_epoch != ordered_stream_->Epoch() ||
       meta.latest_edit_id < ordered_stream_->AppliedWatermark())) {
    active_writer->admission_mu.Unlock();
    mutex_.Unlock();
    install_gate_.unlock();
    return false;
  }
  if (type == kMain) {
    if (new_slot != promote_slot || !slot_envs_.contains(new_slot) ||
        meta.gc_meta.slot_id != new_slot) {
      active_writer->admission_mu.Unlock();
      mutex_.Unlock();
      install_gate_.unlock();
      return false;
    }
    auto s = versions_->ReservePromotionManifest(slot_envs_.at(new_slot).get(),
                                                 SlotRebindGeneration(new_slot),
                                                 file_number_issuer_->next());
    if (s.ok()) {
      const auto next = versions_->NextFileNumberForAuthority();
      file_number_issuer_->RaiseToAtLeast(next);
      file_number_cache_ = {};
      s = PersistIssuerHighWater(next, 0);
    }
    if (!s.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "storage failover MANIFEST reservation failed", s.ToString());
      active_writer->admission_mu.Unlock();
      mutex_.Unlock();
      install_gate_.unlock();
      return false;
    }
  }
  const uint64_t visible_sequence =
      active_writer->last_visible_sequence.load(std::memory_order_acquire);
  bool reservations_match_batches = true;
  for (const auto& entry : active_writer->queue) {
    const auto* writer = entry.writer;
    if (writer->sequence_reserved &&
        (writer->batch == nullptr ||
         WriteBatchInternal::Count(writer->batch) !=
             static_cast<int>(writer->sequence_count))) {
      reservations_match_batches = false;
      break;
    }
  }
  uint64_t rebased_assigned = 0;
  if (!reservations_match_batches ||
      !RebasePendingWriterSequences(active_writer->queue, visible_sequence,
                                    meta.last_sequence, &rebased_assigned)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "storage failover could not rebase queued write reservations",
        " visible=", visible_sequence, " incoming=", meta.last_sequence,
        " assigned=", active_writer->last_assigned_sequence,
        " batches_match=", reservations_match_batches ? 1 : 0);
    active_writer->admission_mu.Unlock();
    mutex_.Unlock();
    install_gate_.unlock();
    return false;
  }
  active_writer->last_assigned_sequence = rebased_assigned;
  active_writer->admission_mu.Unlock();
  if (reservation_table_ != nullptr) {
    reservation_table_->ReleaseAll();
    NotifyProtectionDrainLocked();
  }
  versions_->EvictCurrentSst();
  if (type == kClient) {
    reply->set_previous_applied_edit_id(ordered_stream_->AppliedWatermark());
    ordered_stream_->InstallStorageSnapshot(*versions_, meta);
    NotifyOrderedReportWaiters(meta.latest_edit_id, true);
  } else {
    versions_->InstallFailoverFileset(meta);
  }
  if (type == kMain) {
    ha_failover_scale_.Reset();
  }
  AdvanceWriteSequenceWatermarkLocked(versions_->LastSequence());
  install_transition_lock.unlock();
  install_gate_.unlock();
  {
    int nfiles = 0;
    for (int i = 0; i < config::kNumLevels; ++i) {
      nfiles += versions_->NumLevelFiles(i);
    }
    thread_safe_print::FaTs(
        "apply_install_fileset_done", " type=", static_cast<int>(type),
        " l0=", versions_->NumLevelFiles(0), " files=", nfiles);
  }

  DiscardDagPreheatSlotLocked();
  for (const auto& resource : writer_resources_) {
    if (!resource) continue;
    DiscardPreparedSlotLocked(resource->prepared_slot);
    resource->logfile = nullptr;
    resource->log = nullptr;
    for (auto& entry : resource->imms) {
      if (!entry.old_logfile) continue;
      assert(entry.wal_owner == resource.get() &&
             resource->pending_wal_closes > 0);
      assert(pending_wal_closes_ > 0);
      --resource->pending_wal_closes;
      --pending_wal_closes_;
      delete std::exchange(entry.old_log, nullptr);
      // Deleting the SPDK wrapper would close the WAL on the failed slot.
      entry.old_logfile = nullptr;
    }
  }
  background_work_finished_signal_.SignalAll();
  mutex_.Unlock();

  if (type == kMain && promote_client != nullptr && !pin.empty()) {
    UnrefRemoteVersionArg uarg;
    RpcObjectHandleToPb(pin, uarg.mutable_remote_version());
    UnrefRemoteVersionReply ureply;
    std::string uerr;
    FailoverSyncCall(promote_client, &XzxzServiceTest::Stub::UnrefRemoteVersion,
                     uarg, &ureply, &uerr);
  }

  if (promote >= 0 && static_cast<size_t>(promote) < owners->size()) {
    const auto& peer = (*owners)[promote];
    TakeoverReplicaSlotArg fence;
    fence.set_slot(peer.slot);
    fence.set_new_owner_epoch(peer.owner_epoch);
    fence.set_fence_only(true);
    TakeoverReplicaSlotReply fenced;
    HandleTakeoverReplicaSlot(fence, &fenced);
    if (!fenced.ok()) return false;
  }

  std::vector<StagedAddL0Obligation> removed_add_l0;
  mutex_.Lock();
  if (promote >= 0 && static_cast<size_t>(promote) < owners->size()) {
    {
      std::lock_guard<std::mutex> topology(topology_mu_);
      auto next = std::make_shared<SlotOwners>(*slot_owners_);
      std::erase_if(*next, [promote_slot](const auto& peer) {
        return peer.slot == promote_slot;
      });
      replica_topology_history_.emplace(
          replica_config_epoch_.load(std::memory_order_relaxed),
          std::make_pair(executor_peers_, slot_owners_));
      slot_owners_ = std::move(next);
      replica_config_epoch_.fetch_add(1, std::memory_order_release);
    }
    if (promote_slot >= 0) {
      copy_acked_watermark_.erase(promote_slot);
      TakeRemovedAddL0Locked(*SnapshotSlotOwners(), &removed_add_l0);
    }
  }
  auto& mutable_options = const_cast<Options&>(options_);
  mutable_options.copy_cnt = static_cast<int>(SnapshotSlotOwners()->size());
  mutable_options.which_copy = new_slot;
  source_copy_ = new_slot;
  if (spdk_env_ != nullptr) {
    spdk_env_->SetWhichCopy(static_cast<uint64_t>(new_slot));
  }
  versions_->EvictCurrentSst();
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover_apply new_slot=", new_slot, " promote_idx=", promote,
      " promote_slot=", promote_slot, " copy_cnt=", options_.copy_cnt,
      " source_copy=", source_copy_, " type=", static_cast<int>(type));
  VersionSet* vs = versions_;
  mutex_.Unlock();
  ReleaseStagedAddL0(std::move(removed_add_l0));
  uint64_t verified_alloc_gen = 0;
  const bool continuous_slot_allocator =
      spdk_env_ != nullptr && dead_slot >= 0 && dead_slot != new_slot &&
      spdk_env_->VerifySlotAllocatorContinuous(static_cast<uint64_t>(new_slot),
                                               &verified_alloc_gen);
  const bool need_block_scan = type == kMain && !continuous_slot_allocator;
  std::vector<uint64_t> carried_used_blocks;
  Status collect_s = Status::OK();
  std::thread collect_thr;
  if (need_block_scan) {
    thread_safe_print::FaTs("collect_used_blocks_enter",
                            " type=", static_cast<int>(type));
    auto fileset = meta.fileset;
    collect_thr = std::thread([vs, fileset, &carried_used_blocks, &collect_s] {
      collect_s = vs->CollectDataBlocksUsed(fileset, &carried_used_blocks);
    });
  }
  if (spdk_env_ != nullptr) {
    if (dead_slot >= 0 && dead_slot != new_slot) {
      spdk_env_->FailSlotIoWithoutDetach(static_cast<uint64_t>(dead_slot));
    }
    {
      std::lock_guard<std::mutex> transition_lock(
          storage_failover_transition_mu_);
      MutexLock admission(&writer_context_->admission_mu);
      if (CanApplyFailover(
              writer_context_->sequence_initialized,
              storage_failover_frozen_.load(std::memory_order_acquire),
              storage_failover_epoch_.load(std::memory_order_relaxed),
              arg.failover_epoch())) {
        spdk_env_->AbortFileEnvRetries(false);
      }
    }
  }
  if (collect_thr.joinable()) {
    collect_thr.join();
    thread_safe_print::FaTs("collect_used_blocks_done",
                            " n=", static_cast<int>(carried_used_blocks.size()),
                            " ok=", collect_s.ok() ? 1 : 0);
  }
  mutex_.Lock();

  const auto clear_cancel_if_current = [&] {
    std::lock_guard<std::mutex> transition_lock(
        storage_failover_transition_mu_);
    MutexLock admission(&writer_context_->admission_mu);
    if (CanApplyFailover(
            writer_context_->sequence_initialized,
            storage_failover_frozen_.load(std::memory_order_acquire),
            storage_failover_epoch_.load(std::memory_order_relaxed),
            arg.failover_epoch())) {
      XzGrpcClearCancel();
    }
  };

  Status manifest_s = Status::OK();
  VersionEditLight recovered_l0;
  if (type == kMain) {
    VersionEdit harvest_edit;
    Status harvest_s;
    {
      clear_cancel_if_current();
      thread_safe_print::FaTs("apply_harvest_l0_enter", " batches=",
                              arg.fileset().replica_mem_batches_size());
      spdk_env::DistributedEnvClient::FileRpcBudgetGuard harvest_rpc_budget(30);
      harvest_s = BuildHarvestedReplicaMemL0(arg.fileset(), &harvest_edit);
    }
    if (!harvest_s.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "storage_failover harvest replica mem failed", harvest_s.ToString());
      sync_signal.Notify();
      mutex_.Unlock();
      return false;
    }
    for (auto& [level, file] : harvest_edit.new_files_) {
      if (level == 0) versions_->StampL0File(&file);
    }
    const std::vector<std::pair<int, FileMetaData>>& harvested =
        harvest_edit.new_files_;
    thread_safe_print::FaTs("apply_harvest_l0_done",
                            " files=", static_cast<int>(harvested.size()));
    {
      thread_safe_print::FaTs("apply_logandapply_enter");
      spdk_env::DistributedEnvClient::FileRpcBudgetGuard file_rpc_budget(
          (spdk_env::kBlobfsProxyCopyRegisterDeadlineMs + 999) / 1000);
      manifest_s = versions_->PersistPromotion(&harvest_edit, &mutex_);
      thread_safe_print::FaTs("apply_logandapply_done",
                              " ok=", manifest_s.ok() ? 1 : 0);
      if (!manifest_s.ok()) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "storage_failover LogAndApply failed", manifest_s.ToString());
      }
    }
    if (manifest_s.ok()) {
      recovered_l0.new_files_ = harvested;
      recovered_l0.gc_meta = versions_->current()->GcMeta();
    }
    if (need_block_scan && collect_s.ok() && manifest_s.ok() &&
        !harvest_edit.new_files_.empty()) {
      std::vector<std::vector<FileMetaData>> extra(config::kNumLevels);
      for (const auto& nf : harvest_edit.new_files_) {
        if (nf.first >= 0 && nf.first < static_cast<int>(extra.size())) {
          extra[static_cast<size_t>(nf.first)].push_back(nf.second);
        }
      }
      std::vector<uint64_t> extra_blocks;
      Status extra_s = versions_->CollectDataBlocksUsed(extra, &extra_blocks);
      if (!extra_s.ok()) {
        collect_s = extra_s;
      } else {
        carried_used_blocks.insert(carried_used_blocks.end(),
                                   extra_blocks.begin(), extra_blocks.end());
      }
    }
  }
  if (type == kMain && !manifest_s.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "storage_failover stay frozen: MANIFEST not rewritten");
    clear_cancel_if_current();
    sync_signal.Notify();
    mutex_.Unlock();
    return false;
  }
  ApplyStorageFailoverArg secondary_arg;
  if (type == kMain) {
    secondary_arg.set_new_primary_slot(new_slot);
    secondary_arg.set_failover_epoch(arg.failover_epoch());
    secondary_arg.set_promote_copy_index(promote);
    secondary_arg.set_defer_unfreeze(arg.defer_unfreeze());
    FileSetAndMeta live = versions_->GetAllFilesMeta();
    // The promoted copy has its own numbering. Resume compute propagation
    // after the entire published prefix, even when the copy lagged behind.
    live.authority_epoch = ordered_outbox_->Epoch();
    live.latest_edit_id = last_broadcast_edit_id_;
    auto* local_pin = static_cast<Version*>(
        rpc_objects_.Take(live.remote_version, RpcObjectKind::kVersion));
    if (local_pin != nullptr) local_pin->Unref();
    live.remote_version = {};
    FileSetAndMeta2RecoverVersionReply(live, secondary_arg.mutable_fileset());
    if (need_block_scan && collect_s.ok()) {
      auto* fs = secondary_arg.mutable_fileset();
      fs->clear_used_data_blocks();
      for (uint64_t b : carried_used_blocks) {
        fs->add_used_data_blocks(b);
      }
    }
  }
  mutex_.Unlock();

  if (type == kMain && !BroadcastApplyStorageFailover(secondary_arg)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "storage_failover stay frozen: apply broadcast failed");
    mutex_.Lock();
    clear_cancel_if_current();
    sync_signal.Notify();
    mutex_.Unlock();
    return false;
  }

  if (spdk_env_ != nullptr) {
    thread_safe_print::FaTs("abort_compaction_xzdk_enter",
                            " type=", static_cast<int>(type),
                            " waits=", spdk_env::CountXzdkIoWaits());
    spdk_env_->AbortCompactionXzdkIo();
    thread_safe_print::FaTs("abort_compaction_xzdk_done",
                            " type=", static_cast<int>(type),
                            " waits=", spdk_env::CountXzdkIoWaits());
  }
  mutex_.Lock();

  const uint64_t max_n = versions_->MaxFileNumber();
  if (max_n > 0) {
    versions_->MarkFileNumberUsed(max_n);
  }
  if (file_number_issuer_ != nullptr) {
    file_number_issuer_->RaiseToAtLeast(
        versions_->NextFileNumberForAuthority());
  }
  thread_safe_print::FaTs("report_blocks_used_enter",
                          " type=", static_cast<int>(type));
  Status used_s = Status::OK();
  if (type != kMain && arg.fileset().used_data_blocks_size() > 0) {
    std::vector<uint64_t> blocks(arg.fileset().used_data_blocks().begin(),
                                 arg.fileset().used_data_blocks().end());
    used_s = versions_->ReportDataBlocksUsed(blocks);
  } else if (continuous_slot_allocator) {
    thread_safe_print::FaTs("report_blocks_used_skipped",
                            " type=", static_cast<int>(type),
                            " slot=", new_slot, " gen=", verified_alloc_gen);
  } else if (type == kMain) {
    used_s = collect_s.ok()
                 ? versions_->ReportDataBlocksUsed(carried_used_blocks)
                 : collect_s;
  } else {
    used_s = versions_->ReportCurrentDataBlocksUsed();
  }
  thread_safe_print::FaTs(
      "report_blocks_used_done", " type=", static_cast<int>(type),
      " ok=", used_s.ok() ? 1 : 0, " carried=",
      type == kMain ? static_cast<int>(carried_used_blocks.size())
                    : arg.fileset().used_data_blocks_size());
  if (used_s.ok()) used_s = PublishMainTopology();
  if (!used_s.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "storage_failover stay frozen: block report or topology publication "
        "failed",
        used_s.ToString());
    clear_cancel_if_current();
    sync_signal.Notify();
    mutex_.Unlock();
    return false;
  }

  std::unique_lock<std::mutex> transition_lock(storage_failover_transition_mu_);
  writer_context_->admission_mu.Lock();
  if (!CanApplyFailover(
          writer_context_->sequence_initialized,
          storage_failover_frozen_.load(std::memory_order_acquire),
          storage_failover_epoch_.load(std::memory_order_relaxed),
          arg.failover_epoch())) {
    writer_context_->admission_mu.Unlock();
    mutex_.Unlock();
    return false;
  }
  if (!arg.defer_unfreeze()) {
    not_compact_mode.store(false);
  }
  XzGrpcClearCancel();
  sync_signal.Notify();
  storage_failover_epoch_.store(
      storage_failover_epoch_.load(std::memory_order_relaxed) + 1,
      std::memory_order_relaxed);
  const uint64_t unfreeze_epoch =
      storage_failover_epoch_.load(std::memory_order_relaxed);
  RestoreHandoffPinsLocked();
  writer_context_->admission_mu.Unlock();
  transition_lock.unlock();
  mutex_.Unlock();
  thread_safe_print::FaTs("apply_before_copy_unfreeze",
                          " type=", static_cast<int>(type));
  if (type == kMain) {
    // copy_files. Unfreeze copies only. Compute secondaries still have
    // which_copy on the dead slot; Apply RPC unfreezes them after the
    // switch (s8_31: early SetStorageFrozen(false) flushed Node3).
    BroadcastStorageFrozen(false, arg.failover_epoch(), -1, false);
  }
  thread_safe_print::FaTs("apply_after_copy_unfreeze",
                          " type=", static_cast<int>(type));
  mutex_.Lock();
  thread_safe_print::FaTs("apply_resend_enter",
                          " type=", static_cast<int>(type));
  ResendUnackedCopyEdits(meta.copy_latest_edit_id);
  if (type == kMain && ordered_outbox_copy_ != nullptr &&
      ordered_outbox_copy_->NextEditId() > meta.copy_latest_edit_id + 1) {
    if (GetMinCopyAckedWatermarkLocked() >= meta.copy_latest_edit_id) {
      ordered_outbox_copy_->StartNewEpoch(ordered_outbox_copy_->Epoch() + 1, 0);
      for (const auto& peer : *SnapshotSlotOwners()) {
        copy_acked_watermark_[peer.slot] = 0;
      }
    } else {
      ordered_outbox_copy_->RollbackAfter(meta.copy_latest_edit_id);
    }
  }
  if (!recovered_l0.new_files_.empty()) {
    const auto targets = SnapshotSlotOwners();
    const int count = CopyRpcFanout(targets->size());
    const std::vector<SlotOwnerPeer> peers(targets->begin(),
                                           targets->begin() + count);
    for (auto& file : recovered_l0.new_files_) {
      VersionEditLight single;
      single.gc_meta = recovered_l0.gc_meta;
      single.new_files_.push_back(std::move(file));
      StageOrDeliverAddL0(peers, single, ordered_outbox_->Epoch());
    }
  }
  thread_safe_print::FaTs("apply_resend_done",
                          " type=", static_cast<int>(type));
  std::unique_lock<std::mutex> terminal_transition_lock(
      storage_failover_transition_mu_);
  if (!storage_failover_frozen_.load(std::memory_order_acquire) ||
      storage_failover_epoch_.load(std::memory_order_relaxed) !=
          unfreeze_epoch) {
    mutex_.Unlock();
    return false;
  }
  if (!bg_error_.ok()) {
    thread_safe_print::ThreadSafePrintLine("storage_failover clear bg_error ",
                                           bg_error_.ToString());
    bg_error_ = Status::OK();
    has_bg_error_.store(false, std::memory_order_release);
  }
  InvalidateFlushTokensLocked();
  AdmissionReset(&bg_admission_);
  bg_admitted_kinds_.clear();
  background_compaction_scheduled_cnt_.store(0, std::memory_order_relaxed);
  if (type == kMain) {
    new_files_unitl_last_sync.clear();
    deleted_files_until_last_sync.clear();
    copy_sync_staged_.store(false, std::memory_order_relaxed);
    const uint64_t reset_batch =
        post_failover_replication_batch_size_.load(std::memory_order_acquire);
    replication_batch_size_.store(reset_batch, std::memory_order_release);
    thread_safe_print::FaTs("replication_batch_reset", " value=", reset_batch);
    copy_sync_flush_after_failover_ = true;
  }
  if (arg.defer_unfreeze()) {
    storage_failover_freeze_copy_index_.store(-1, std::memory_order_release);
    deferred_failover_unfreeze_.store(true, std::memory_order_release);
    terminal_transition_lock.unlock();
    mutex_.Unlock();
    thread_safe_print::FaTs("apply_local_done",
                            " type=", static_cast<int>(type));
    return true;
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
  const char* skip_reason = nullptr;
  const bool skip_res = ShouldSkipNewReservation(&skip_reason);
  const int unfreeze_l0 = versions_->NumLevelFiles(0);
  const bool arm_ha_l0 = unfreeze_l0 >= config::L0CompactionTrigger();
  ha_l0_compaction_drain_.store(arm_ha_l0, std::memory_order_release);
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover unfreeze epoch=", unfreeze_epoch, " has_imm=", has_imm,
      " flushing=", flushing,
      " pending_edit=", pending_edit_count_.load(std::memory_order_relaxed),
      " l0=", unfreeze_l0,
      " score=", versions_->current()->GetCompactionScore(), " reserved_jobs=",
      reservation_table_ != nullptr ? reservation_table_->ReservedJobCount()
                                    : -1,
      " skip_res=", skip_res ? skip_reason : "none",
      " type=", static_cast<int>(type));
  ArmPostUnfreezeWriteProbes();
  storage_failover_frozen_.store(
      wait_main_.waiting.load(std::memory_order_relaxed),
      std::memory_order_release);
  NotifyGcFloorReporter();
  writer_attempt_cv_.SignalAll();
  storage_failover_cv_.SignalAll();
  background_work_finished_signal_.SignalAll();
  terminal_transition_lock.unlock();
  thread_safe_print::FaTs("apply_unfreeze_signaled", " l0=", unfreeze_l0,
                          " type=", static_cast<int>(type),
                          " waits=", spdk_env::CountXzdkIoWaits());
  if (!arm_ha_l0) {
    thread_safe_print::FaTs("l0_drain_cleared", " l0=", unfreeze_l0,
                            " type=", static_cast<int>(type));
  }
  spdk_env::DumpFaCqErrSummary("apply_unfreeze");
  g_fa_msc_unfreeze.store(true, std::memory_order_relaxed);
  g_fa_bg_unfreeze.store(true, std::memory_order_relaxed);
  g_fa_makeroom_l0.store(true, std::memory_order_relaxed);
  g_fa_copy_sync_run.store(true, std::memory_order_relaxed);
  MaybeScheduleCompaction();
  mutex_.Unlock();
  thread_safe_print::FaTs("apply_local_done", " type=", static_cast<int>(type));
  return true;
}

int DBImpl::PickFreezeCopyIndexLocked() const {
  const auto owners = SnapshotSlotOwners();
  std::vector<CopyRecoverScore> scores;
  scores.reserve(owners->size());
  for (size_t i = 0; i < owners->size(); ++i) {
    CopyRecoverScore score;
    score.index = static_cast<int>(i);
    const int slot = (*owners)[i].slot;
    auto it = copy_acked_watermark_.find(slot);
    score.watermark = it == copy_acked_watermark_.end() ? 0 : it->second;
    scores.push_back(score);
  }
  return PickPreferredCopyIndex(scores);
}

bool DBImpl::GetFromCopyIndex(int index, const Slice& key, uint64_t snapshot,
                              std::string* value, Status* s) {
  const auto owners = SnapshotSlotOwners();
  if (index < 0 || static_cast<size_t>(index) >= owners->size() ||
      (*owners)[static_cast<size_t>(index)].client == nullptr) {
    *s = Status::IOError("no live copy for get");
    return false;
  }
  GetArg arg;
  arg.set_key(key.data(), key.size());
  arg.set_snapshot_sequence_number(snapshot);
  arg.set_mem_only(false);
  const auto& peer = (*owners)[static_cast<size_t>(index)];
  arg.set_target_slot(peer.slot);
  arg.set_for_replica_slot(true);
  arg.set_owner_epoch(peer.owner_epoch);
  GetReply reply;
  std::string err;
  if (!FailoverSyncCall((*owners)[static_cast<size_t>(index)].client,
                        &XzxzServiceTest::Stub::Get, arg, &reply, &err)) {
    *s = Status::IOError(err);
    return false;
  }
  *value = std::move(*reply.mutable_value());
  *s = GetWriteRpcDbStatus(reply);
  return true;
}

std::vector<DBImpl::ReplicaMemRecoveryGroup> DBImpl::SnapshotReplicaMem() {
  std::vector<ReplicaMemRecoveryGroup> snapshot;
#ifdef REPLICA_MEM
  if (tmp_mem_in_copy_node_lock == nullptr) return snapshot;
  for (size_t i = 0; i < tmp_mem_in_copy_node.size(); ++i) {
    const auto source = i / mem_replica_slot_stride_;
    if (source >= compute_node_ids_.size()) break;
    pthread_spin_lock(&tmp_mem_in_copy_node_lock[i]);
    for (const auto& entry : tmp_mem_in_copy_node[i]) {
      entry.second.ForEachPending(
          [&](uint64_t epoch, uint64_t mem_seq, const TmpMemData& data) {
            auto& group = snapshot.emplace_back();
            group.meta.set_source_boot_inc(entry.first);
            group.meta.set_writer_generation(data.writer_generation);
            group.meta.set_wal_file_number(data.wal_file_number);
            group.meta.set_source_node_id(compute_node_ids_[source]);
            group.meta.set_config_epoch(epoch);
            group.meta.set_mem_seq(mem_seq);
            group.meta.set_target_slot(i % mem_replica_slot_stride_);
            group.meta.set_total_bytes(data.tmp_data.size());
            group.meta.set_batch_count(data.batch_count);
            group.frames = data.tmp_data;
          });
    }
    pthread_spin_unlock(&tmp_mem_in_copy_node_lock[i]);
  }
#endif
  return snapshot;
}

Status DBImpl::ReplicaMemRecoveryGroup::Seed(MemTable* mem) {
  std::unique_ptr<Iterator> iter(mem->NewIterator());
  size_t start = 0;
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    ParsedInternalKey entry;
    if (!ParseInternalKey(iter->key(), &entry))
      return Status::Corruption("invalid survivor key");
    if (frames.empty() || frames.size() - start >= 1024 * 1024) {
      meta.set_batch_count(meta.batch_count() + 1);
      PutFixed64(&frames, meta.batch_count());
      PutFixed32(&frames, 0);
      start = frames.size();
    }
    PutFixed64(&frames, entry.sequence);
    PutFixed32(&frames, 1);
    frames.push_back(entry.type);
    PutLengthPrefixedSlice(&frames, entry.user_key);
    if (entry.type == kTypeValue)
      PutLengthPrefixedSlice(&frames, iter->value());
    EncodeFixed32(frames.data() + start - 4, frames.size() - start);
  }
  meta.set_total_bytes(frames.size());
  return iter->status();
}

Status DBImpl::CaptureSurvivingTables() {
  mutex_.AssertHeld();
  const auto old = compute_node_ids_.front();
  const auto& authority = main_authority_;
  auto* client =
      grpc_client_cache.GetClientHighParallel(authority.main_rpc_endpoint)
          .get();
  std::lock_guard send(replica_send_mu_);
  if (replica_inflight_ || !replica_pending_.empty())
    return Status::Aborted("survivor replication still active");
  Status status;
  for (const auto& context : writer_resources_) {
    if (!context) continue;
    context->ForEachMemTableNewestFirst([&](MemTable* mem) {
      const auto seq = mem->ReplicaSeq();
      const auto binding = replica_mem_binding_refs_.Find(seq);
      if (!status.ok() || !binding ||
          std::none_of(binding->targets.begin(), binding->targets.end(),
                       [old](const auto& t) { return t.node_id == old; }))
        return;
      auto next = std::make_shared<ReplicaMemBinding>();
      next->config_epoch = authority.replica_config_epoch + 1;
      next->source_boot_inc = binding->source_boot_inc;
      next->writer_generation = binding->writer_generation;
      next->wal_file_number = binding->wal_file_number;
      next->targets = binding->targets;
      for (auto& target : next->targets) {
        if (target.node_id == old) {
          target.node_id = authority.main_node_id;
          target.client = client;
        }
      }
      ReplicaMemRecoveryGroup group;
      status = group.Seed(mem);
      if (!status.ok()) return;
      next->next_batch_id.store(group.meta.batch_count() + 1);
      replica_mem_binding_refs_.Retire(seq);
      replica_mem_binding_refs_.Bind(seq, next);
      if (group.frames.empty()) return;
      group.meta.set_source_node_id(LocalProcessIdentity().physical_node_id);
      group.meta.set_source_boot_inc(next->source_boot_inc);
      group.meta.set_config_epoch(next->config_epoch);
      group.meta.set_mem_seq(seq);
      group.meta.set_writer_generation(next->writer_generation);
      group.meta.set_wal_file_number(next->wal_file_number);
      replica_mem_recovery_groups_.push_back(std::move(group));
    });
  }
  return status;
}

void DBImpl::CaptureReplicaMemForRecovery(const RpcObjectHandle& pin,
                                          RecoverVersionReply* reply) {
  mutex_.AssertHeld();
  replica_mem_recovery_pin_ = pin;
  replica_mem_recovery_groups_ = SnapshotReplicaMem();
  if (type == kClient && wait_main_.waiting.load() &&
      main_authority_.state == MainAuthorityState::kRecovering) {
    const auto status = CaptureSurvivingTables();
    if (!status.ok()) reply->set_replica_mem_error(status.ToString());
  }
  reply->set_replica_mem_group_count(replica_mem_recovery_groups_.size());
  for (const auto& group : replica_mem_recovery_groups_) {
    *reply->add_replica_mem_groups() = group.meta;
  }
}

Status DBImpl::HarvestReplicaMem(ReplicaMemHarvestMerger* merger) {
  const auto executors = SnapshotExecutorPeers();
  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  auto ingest = [&](uint32_t holder, const ReplicaMemGroupMeta& meta,
                    const std::string& bytes) {
    if (meta.config_epoch() == 0 || meta.mem_seq() == 0 ||
        meta.target_slot() < 0 || meta.source_boot_inc() == 0 ||
        meta.wal_file_number() == 0 || bytes.size() != meta.total_bytes()) {
      return Status::Corruption("invalid replica memory harvest metadata");
    }
    return merger->Ingest({meta.source_node_id(), meta.config_epoch(),
                           meta.mem_seq(), meta.source_boot_inc()},
                          holder, meta.target_slot(), bytes, meta.batch_count(),
                          {meta.writer_generation(), meta.wal_file_number()});
  };
  for (const auto& peer : *executors) {
    if (peer.node_id == self) {
      for (const auto& group : SnapshotReplicaMem()) {
        const Status s = ingest(self, group.meta, group.frames);
        if (!s.ok()) return s;
      }
      continue;
    }

    RecoverVersionArg request;
    spdk_env::EncodeProcessIdentity(LocalProcessIdentity(),
                                    request.mutable_requester());
    request.set_harvest_replica_mem(true);
    RecoverVersionReply snapshot;
    std::string error;
    if (!FailoverSyncCall(peer.client, &XzxzServiceTest::Stub::RecoverVersion,
                          request, &snapshot, &error)) {
      return Status::IOError("capture replica memory", error);
    }
    if (!snapshot.has_remote_version()) {
      return Status::Corruption("replica memory harvest is missing its pin");
    }

    Status s;
    RecoverVersionArg cursor;
    *cursor.mutable_replica_mem_snapshot() = snapshot.remote_version();
    if (!snapshot.replica_mem_error().empty() ||
        snapshot.replica_mem_group_count() !=
            static_cast<uint32_t>(snapshot.replica_mem_groups_size())) {
      s = Status::Corruption("replica memory harvest group count");
    }
    for (int i = 0; s.ok() && i < snapshot.replica_mem_groups_size(); ++i) {
      const auto& meta = snapshot.replica_mem_groups(i);
      cursor.set_replica_mem_group(i);
      std::string bytes;
      while (bytes.size() < meta.total_bytes()) {
        cursor.set_replica_mem_offset(bytes.size());
        RecoverVersionReply page;
        if (!FailoverSyncCall(peer.client,
                              &XzxzServiceTest::Stub::RecoverVersion, cursor,
                              &page, &error) ||
            !page.replica_mem_error().empty() ||
            page.replica_mem_batches_size() != 1 ||
            page.replica_mem_batches(0).empty() ||
            page.replica_mem_group_size() != meta.total_bytes() ||
            page.replica_mem_batches(0).size() >
                meta.total_bytes() - bytes.size()) {
          s = Status::IOError("read replica memory page",
                              error + page.replica_mem_error());
          break;
        }
        bytes.append(page.replica_mem_batches(0));
      }
      if (s.ok()) s = ingest(peer.node_id, meta, bytes);
    }
    UnrefRemoteVersionArg release;
    *release.mutable_remote_version() = snapshot.remote_version();
    UnrefRemoteVersionReply released;
    if (!FailoverSyncCall(peer.client,
                          &XzxzServiceTest::Stub::UnrefRemoteVersion, release,
                          &released, &error) &&
        s.ok()) {
      s = Status::IOError("release replica memory snapshot", error);
    }
    if (!s.ok()) return s;
  }
  return Status::OK();
}

#ifdef REPLICA_MEM
std::vector<DBImpl::ReplicaTarget> DBImpl::ReplicaTargets(
    uint32_t source, const ReplicaMemBinding& binding) const {
  const auto live = SnapshotExecutorPeers();
  std::vector<ReplicaTarget> targets;
  std::set<uint32_t> occupied{source};
  const auto writer = std::find_if(
      live->begin(), live->end(),
      [source](const auto& peer) { return peer.node_id == source; });
  if (writer == live->end()) return targets;
  for (const auto& target : binding.targets) {
    if (std::any_of(live->begin(), live->end(), [&](const auto& peer) {
          return peer.node_id == target.node_id;
        })) {
      targets.push_back(target);
      occupied.insert(target.node_id);
    }
  }
  const size_t base = writer - live->begin();
  for (const auto& target : binding.targets) {
    if (occupied.contains(target.node_id)) continue;
    for (size_t offset = 0; offset < live->size(); ++offset) {
      const auto& replacement =
          (*live)[(base + target.target_slot + offset) % live->size()];
      if (replacement.client == nullptr ||
          replacement.ip == my_config::g_xz_config.GetMainNodeIp() ||
          occupied.contains(replacement.node_id))
        continue;
      targets.push_back(
          {replacement.node_id, target.target_slot, replacement.client});
      occupied.insert(replacement.node_id);
      break;
    }
  }
  return targets;
}
#endif

Status DBImpl::RepairReplicaMem(std::optional<uint32_t> dead,
                                const ReplicaMemHarvestMerger& merger) {
#ifdef REPLICA_MEM
  const uint32_t self = LocalProcessIdentity().physical_node_id;
  decltype(replica_topology_history_) history;
  {
    std::lock_guard lock(topology_mu_);
    history = replica_topology_history_;
  }
  const bool takeover =
      !main_started_clients_ &&
      main_authority_.state == MainAuthorityState::kRecovering;
  for (const auto& [key, batches] : merger.groups()) {
    const auto [source, epoch, seq, boot] = key;
    const uint64_t last = merger.ContiguousPrefixEnd(key);
    if (source == dead || last == 0) continue;
    if (takeover &&
        merger.IsCompleted(key, versions_->SourceTableCompletions()))
      continue;
    const auto topology = history.find(epoch);
    if (topology == history.end()) {
      if (!dead)
        return Status::Corruption("missing takeover replication topology");
      continue;
    }
    const auto& [old_peers, old_slots] = topology->second;
    const auto writer = std::find_if(
        old_peers->begin(), old_peers->end(),
        [node = source](const auto& peer) { return peer.node_id == node; });
    if (writer == old_peers->end()) {
      if (takeover) return Status::Corruption("missing survivor executor");
      continue;
    }
    const auto source_order =
        std::find(compute_node_ids_.begin(), compute_node_ids_.end(), source);
    if (source_order == compute_node_ids_.end()) {
      return Status::Corruption("unknown replica memory source");
    }
    ReplicaMemBinding binding;
    std::set<uint32_t> seen;
    for (const auto& slot : *old_slots) {
      const int index = ReplicaPlacement::MemTableReceiverIndex(
          writer - old_peers->begin(), slot.slot, old_peers->size());
      if (index < 0) continue;
      const auto& holder = (*old_peers)[index];
      if (seen.insert(holder.node_id).second) {
        binding.targets.push_back({holder.node_id, slot.slot, holder.client});
      }
    }
    if (takeover && dead && !seen.contains(self))
      return Status::Aborted("replacement receiver missing from placement");
    const auto& metadata = merger.TableBinding(key);
    for (const auto& target : ReplicaTargets(source, binding)) {
      for (const auto& [id, batch] : batches) {
        if (id > last) break;
        if (batch.locations.contains({target.node_id, target.target_slot}))
          continue;
        WriteRptArg write;
        write.set_which_node(source_order - compute_node_ids_.begin());
        write.set_which_mem(seq);
        write.set_config_epoch(epoch);
        write.set_source_boot_inc(boot);
        write.set_writer_generation(metadata.writer_generation);
        write.set_wal_file_number(metadata.wal_file_number);
        write.set_batch_id(id);
        write.set_target_slot(target.target_slot);
        write.add_batches(batch.payload);
        WriteRptReply reply;
        std::string error;
        if (target.node_id == self) {
          HandleWriteRpt(write, &reply);
        } else if (!FailoverSyncCall(target.client,
                                     &XzxzServiceTest::Stub::WriteRpt, write,
                                     &reply, &error)) {
          return Status::IOError("repair replica memory flight", error);
        }
        if (takeover && !reply.accepted())
          return Status::Aborted("replica repair rejected");
      }
    }
  }
#endif
  return Status::OK();
}

Status RetireDeadWals(uint64_t client, uint64_t previous,
                      const std::vector<FileNumberRange>& leases,
                      const std::set<uint64_t>& covered, VersionEdit* edit) {
  uint64_t limit = previous;
  for (const auto& range : leases) limit = std::max(limit, range.limit);
  if (!covered.empty()) {
    if (*covered.rbegin() == UINT64_MAX)
      return Status::Corruption("invalid recovered WAL number");
    limit = std::max(limit, *covered.rbegin() + 1);
  }
  if (limit > previous)
    edit->SetClientLogNumber(client, limit);
  else
    edit->empty = true;
  return Status::OK();
}

Status DBImpl::RecoverDeadComputeReplicaMem(
    const ConfirmedComputeFailure& failure,
    const ReplicaMemHarvestMerger& merger) {
  const auto dead = failure.dead_node_id;
  const auto boot = failure.dead_boot_inc;
  const auto storage_epoch =
      storage_failover_epoch_.load(std::memory_order_acquire);
  const auto storage_transition =
      storage_freeze_transition_id_.load(std::memory_order_acquire);
  const auto source_node =
      std::find(compute_node_ids_.begin(), compute_node_ids_.end(), dead);
  if (source_node == compute_node_ids_.end()) {
    return Status::InvalidArgument("unknown replica memory recovery source");
  }
  const int source_index = source_node - compute_node_ids_.begin();
  const auto retired = std::find(client_follower_node_ids_.begin(),
                                 client_follower_node_ids_.end(), dead);
  if (retired == client_follower_node_ids_.end()) {
    return Status::InvalidArgument(
        "dead replica memory source is not a secondary");
  }
  const size_t client = retired - client_follower_node_ids_.begin();
  std::set<uint64_t> covered_wals;
  const auto cover_old = [&](uint64_t generation) EXCLUSIVE_LOCKS_REQUIRED(
                             mutex_) {
    for (const auto& [id, barrier] : flush_order_barriers_) {
      if (id > generation) break;
      auto it = barrier.pending_epochs.find(dead);
      if (it == barrier.pending_epochs.end()) continue;
      const auto sealed_epoch = it->second;
      if (covered_wals.empty()) {
        auto empty = std::make_unique<VersionEdit>();
        empty->SetClientLogNumber(client,
                                  versions_->EffectiveClientLogNumber(client));
        auto status = InstallComputeRecoveryEdit(
            std::move(empty), storage_epoch, storage_transition, 0);
        if (!status.ok()) return status;
        std::lock_guard state(executor_outputs_mu_);
        confirmed_compute_failures_.at(dead).recovery_edit_id =
            last_completed_client_edit_id_;
      }
      if (storage_failover_frozen_ ||
          storage_epoch != storage_failover_epoch_ ||
          storage_transition != storage_freeze_transition_id_) {
        return Status::Aborted("storage changed during old writer recovery");
      }
      MarkHandoffSourceFlushedLocked(dead, sealed_epoch);
      break;
    }
    return Status::OK();
  };
  for (const auto& key : merger.RecoveryOrder()) {
    const auto [source, epoch, mem_seq, source_boot] = key;
    if (source != dead || (boot != 0 && source_boot != boot)) continue;
    const SourceTableFlush flush{
        {source, source_boot, mem_seq}, source_index, epoch, true};
    MutexLock lock(&mutex_);
    const auto& binding = merger.TableBinding(key);
    auto gate = cover_old(binding.writer_generation);
    if (!gate.ok()) return gate;
    const bool completed =
        merger.IsCompleted(key, versions_->SourceTableCompletions());
    if (completed) {
      retry_source_table_retirements_.insert(flush.key);
      RetrySourceTableRetirementsLocked();
      covered_wals.insert(binding.wal_file_number);
      continue;
    }
    if (!merger.ContiguousPrefixEnd(key)) continue;
    gate = AwaitRecoveryGenerationLocked(dead, binding.writer_generation,
                                         storage_epoch, storage_transition);
    if (!gate.ok()) return gate;
    if (storage_failover_frozen_.load(std::memory_order_acquire) ||
        storage_epoch !=
            storage_failover_epoch_.load(std::memory_order_relaxed) ||
        storage_transition !=
            storage_freeze_transition_id_.load(std::memory_order_relaxed)) {
      return Status::Aborted("storage changed during replica memory recovery");
    }
    if (!bg_error_.ok()) return bg_error_;
    auto edit = std::make_unique<VersionEdit>();
    MemTable* mem = new MemTable(internal_comparator_);
    mem->Ref();
    auto release_mem = gsl::finally([&] { mem->Unref(); });
    uint64_t sequence = 0;
    Status status = merger.ReplayPrefix(key, mem, &sequence);
    if (!status.ok()) return status;
    if (sequence != 0) {
      status = WriteLevel0Table(mem, edit.get(), true);
      if (!status.ok()) return status;
    }
    status = InstallComputeRecoveryEdit(std::move(edit), storage_epoch,
                                        storage_transition, sequence, flush);
    if (!status.ok()) return status;
    covered_wals.insert(binding.wal_file_number);
    std::lock_guard state(executor_outputs_mu_);
    auto& recovery = confirmed_compute_failures_.at(dead);
    recovery.recovered_sequence =
        std::max(recovery.recovered_sequence, sequence);
    recovery.recovery_edit_id = last_completed_client_edit_id_;
  }
  MutexLock lock(&mutex_);
  auto covered = cover_old(UINT64_MAX);
  if (!covered.ok()) return covered;
  const auto& floors = versions_->log_number_of_each_client_;
  const auto previous = floors.find(client);
  auto edit = std::make_unique<VersionEdit>();
  auto status = RetireDeadWals(
      client, previous == floors.end() ? 0 : previous->second,
      authority_->FileNumberLeasesFor({dead, boot}), covered_wals, edit.get());
  if (!status.ok()) return status;
  const bool advance_floor = !VersionSet::IsNoopEdit(*edit);
  if (advance_floor) {
    status = InstallComputeRecoveryEdit(std::move(edit), storage_epoch,
                                        storage_transition, 0);
    if (!status.ok()) return status;
    std::lock_guard state(executor_outputs_mu_);
    confirmed_compute_failures_.at(dead).recovery_edit_id =
        last_completed_client_edit_id_;
  }
  if (storage_failover_frozen_ || storage_epoch != storage_failover_epoch_ ||
      storage_transition != storage_freeze_transition_id_) {
    return Status::Aborted("storage changed during replica memory recovery");
  }
  for (uint64_t wal : covered_wals) NoteObsoleteWalLocked(wal, client);
  return Status::OK();
}

Status DBImpl::AwaitRecoveryGenerationLocked(uint32_t source,
                                             uint64_t generation,
                                             uint64_t epoch,
                                             uint64_t transition) {
  const auto deadline =
      std::chrono::steady_clock::now() + kXzGrpcDefaultTimeout;
  while (ShouldDeferFlushInstallLocked(source, generation)) {
    if (!bg_error_.ok()) return bg_error_;
    if (shutting_down_ || storage_failover_frozen_ ||
        epoch != storage_failover_epoch_ ||
        transition != storage_freeze_transition_id_) {
      return Status::Aborted(
          "recovery interrupted while waiting for old writers");
    }
    if (std::chrono::steady_clock::now() >= deadline)
      return Status::Aborted("timed out waiting for old writer installation");
    background_work_finished_signal_.WaitUntil(deadline);
  }
  return Status::OK();
}

Status DBImpl::InstallComputeRecoveryEdit(
    std::unique_ptr<VersionEdit> edit, uint64_t storage_epoch,
    uint64_t storage_transition, uint64_t sequence,
    std::optional<SourceTableFlush> flush) {
  mutex_.AssertHeld();
  const uint64_t output =
      edit->new_files_.empty() ? 0 : edit->new_files_.front().second.number;
  if (output != 0) pending_outputs_.insert(output);
  my_signal::MySignal installed;
  Status status;
  EnqueuePendingEdit(
      new LazyAppendLogArg{.edit = edit.release(),
                           .signal = &installed,
                           .apply_status = &status,
                           .storage_failover_epoch = storage_epoch,
                           .storage_freeze_transition_id = storage_transition,
                           .max_installed_sequence = sequence,
                           .compute_recovery_install = true,
                           .recovery_flush = std::move(flush)});
  ScheduleMainEditApply();
  mutex_.Unlock();
  installed.Wait();
  mutex_.Lock();
  if (!status.ok() && output != 0) {
    pending_outputs_.erase(output);
    if (storage_epoch ==
        storage_failover_epoch_.load(std::memory_order_acquire)) {
      NoteAbandonedSstLocked(output);
    }
  }
  return status;
}

void DBImpl::ReadReplicaMemRecoveryPage(const RecoverVersionArg& request,
                                        RecoverVersionReply* reply) {
  MutexLock lock(&mutex_);
  const auto pin = RpcObjectHandleFromPb(request.replica_mem_snapshot());
  const auto group = request.replica_mem_group();
  const auto offset = request.replica_mem_offset();
  if (pin.empty() || !(pin == replica_mem_recovery_pin_) ||
      group >= replica_mem_recovery_groups_.size() ||
      offset >= replica_mem_recovery_groups_[group].frames.size()) {
    reply->set_replica_mem_error("invalid replica memory recovery cursor");
    return;
  }
  const auto& data = replica_mem_recovery_groups_[group].frames;
  constexpr size_t kMaxPageBytes = kXzGrpcMaxMessageBytes / 2;
  reply->set_replica_mem_group_size(data.size());
  reply->add_replica_mem_batches(data.data() + offset,
                                 std::min(data.size() - offset, kMaxPageBytes));
}

Status DBImpl::BuildHarvestedReplicaMemL0(const RecoverVersionReply& fileset,
                                          VersionEdit* edit) {
  mutex_.AssertHeld();
  if (fileset.replica_mem_groups_size() != fileset.replica_mem_batches_size())
    return Status::Corruption("missing promotion table identity");
  SkipCopyRpcFanoutGuard no_copy_register;
  uint64_t high = 0;
  for (int i = 0; i < fileset.replica_mem_batches_size();) {
    const auto generation = fileset.replica_mem_groups(i).writer_generation();
    auto* mem = new MemTable(internal_comparator_);
    mem->Ref();
    auto release = gsl::finally([&] { mem->Unref(); });
    do {
      const auto& group = fileset.replica_mem_groups(i);
      if (ShouldDeferFlushInstallLocked(group.source_node_id(), generation))
        return Status::Aborted("promotion overtook old writer");
      auto s = WriteBatchInternal::InsertConcatenated(
          fileset.replica_mem_batches(i), mem, &high);
      if (!s.ok()) return s;
      ++i;
    } while (i < fileset.replica_mem_batches_size() &&
             fileset.replica_mem_groups(i).writer_generation() == generation);
    if (i < fileset.replica_mem_batches_size() &&
        fileset.replica_mem_groups(i).writer_generation() < generation)
      return Status::Corruption("unordered promotion tables");
    auto s = WriteLevel0Table(mem, edit, true);
    if (!s.ok()) return s;
  }
  if (high > 0) {
    versions_->SetLastSequence(high);
    AdvanceWriteSequenceWatermarkLocked(versions_->LastSequence());
  }
  return Status::OK();
}

void DBImpl::ResendUnackedCopyEdits(uint64_t to_edit_id) {
  const auto owners = SnapshotSlotOwners();
  if (type != kMain || ordered_outbox_copy_ == nullptr || owners->empty()) {
    return;
  }
  // Only edits the promoted copy already applied exist on the new primary.
  // Edits past that watermark live only on the dead slot; opening them
  // from source_copy=new_slot returns "no clusters".
  if (to_edit_id == 0) {
    return;
  }
  const uint64_t min_wm = GetMinCopyAckedWatermarkLocked();
  if (min_wm >= to_edit_id) {
    return;
  }
  std::vector<OrderedVersionEdit> edits;
  const Status gs =
      ordered_outbox_copy_->GetEdits(min_wm + 1, to_edit_id, &edits);
  if (!gs.ok() || edits.empty()) {
    return;
  }
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover resend unacked copy edits count=", edits.size(),
      " source_copy=", source_copy_, " from_id=", min_wm + 1,
      " to_id=", to_edit_id);
  mutex_.Unlock();
  for (const auto& oe : edits) {
    SyncVersionArg arg;
    arg.set_source_copy(source_copy_);
    OrderedVersionEditToPb(oe, arg.mutable_ordered_edit(), true);
    for (const auto& peer : *owners) {
      if (peer.client == nullptr) {
        continue;
      }
      SyncVersionArg peer_arg = arg;
      peer_arg.set_target_slot(peer.slot);
      peer_arg.set_owner_epoch(peer.owner_epoch);
      const auto call = XZ_GRPC_SYNC_CALL(peer.client, SyncVersion, peer_arg);
      if (!call->GetStatus()->ok()) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "storage_failover SyncVersion RPC failed:",
            call->GetStatus()->error_message());
      }
    }
  }
  mutex_.Lock();
}

bool DBImpl::WaitForSlotCompactionIdle(int slot, int timeout_sec) const {
  const auto it = slot_copy_state_.find(slot);
  return it == slot_copy_state_.end() ||
         it->second.WaitForSlotCompactionIdle(slot, timeout_sec);
}

bool DBImpl::SlotCopyState::WaitForSlotCompactionIdle(int slot,
                                                      int timeout_sec) const {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(timeout_sec);
  while (const auto active =
             active_compactions.load(std::memory_order_acquire)) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica quiesce timeout slot=", slot, " active=", active);
      return false;
    }
    std::this_thread::sleep_until(
        std::min(deadline, now + std::chrono::milliseconds(10)));
  }
  return true;
}

bool DBImpl::NormalizeAddReplicaMembers(AddReplicaArg* arg) const {
  const auto& config = my_config::g_xz_config;
  if (arg->slot() < 0 || !slot_envs_.contains(arg->slot()) ||
      !config.HasStorageTopology()) {
    return false;
  }
  auto members = spdk_env::SlotReplacementMembers(*arg);
  if (!spdk_env::NormalizeSlotReplacementMembers(
          arg->slot(), &members, config.GetStorageNodeNamesForEachCopy(),
          config.GetStorageNodeIpMap(), config.GetClusterIpPrefix())) {
    return false;
  }
  const auto& compute_ips = config.GetComputeNodeIpList();
  for (int i = 0; i < arg->members_size(); ++i) {
    const auto& member = members[i];
    if (std::find(compute_ips.begin(), compute_ips.end(), member.new_ip) !=
        compute_ips.end()) {
      return false;
    }
    arg->mutable_members(i)->set_bdev_name(member.bdev_name);
  }
  return true;
}

bool DBImpl::QuiesceForAddReplicaRebind(const AddReplicaArg& arg) {
  thread_safe_print::FaTs("add_replica_quiesce_enter");
  if (spdk_env_ != nullptr) {
    for (const auto& member : arg.members()) {
      spdk_env_->AbortIoToStorageIp(member.old_storage_ip());
    }
  }
  if (!PauseAndDrainReplicaCopiesForSlot(arg.slot())) return false;
  if (auto owner = GetReplicaSlotOwner(arg.slot())) owner->PausePublish(true);
  DropPrecreatedSstForSlot(arg.slot());
  AddReplicaArg q = arg;
  q.set_stage(kAddReplicaQuiesceStage);
  if (!BroadcastAddReplica(q)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica quiesce broadcast failed");
    return false;
  }
  const bool idle_ok = WaitForSlotCompactionIdle(
      arg.slot(), kAddReplicaSubcompactionQuiesceTimeoutSec);
  thread_safe_print::FaTs("add_replica_quiesce_done", " ok=", idle_ok ? 1 : 0);
  return idle_ok;
}

bool DBImpl::BroadcastAddReplica(const AddReplicaArg& arg) {
  if (AddReplicaAborted()) return false;
  const auto owners = SnapshotSlotOwners();
  thread_safe_print::FaTs("add_replica_broadcast_enter",
                          " stage=", arg.stage());
  std::atomic<bool> ok{true};
  std::mutex err_mu;
  std::string err;
  auto call_one = [&](auto* client, const char* kind, int id, int target_slot,
                      uint64_t owner_epoch) {
    if (AddReplicaAborted()) {
      ok.store(false, std::memory_order_relaxed);
      return;
    }
    thread_safe_print::FaTs("add_replica_broadcast_peer_enter", " kind=", kind,
                            " id=", id, " stage=", arg.stage());
    AddReplicaArg peer_arg = arg;
    peer_arg.set_target_slot(target_slot);
    peer_arg.set_for_replica_slot(target_slot >= 0);
    if (target_slot >= 0) peer_arg.set_owner_epoch(owner_epoch);
    AddReplicaReply reply;
    std::string e;
    const bool this_ok =
        FailoverSyncCall(client, &XzxzServiceTest::Stub::AddReplica, peer_arg,
                         &reply, &e, std::chrono::seconds(180)) &&
        reply.error().empty();
    if (!this_ok) {
      ok.store(false, std::memory_order_relaxed);
      std::lock_guard<std::mutex> g(err_mu);
      err = reply.error().empty() ? e : reply.error();
    }
    thread_safe_print::FaTs("add_replica_broadcast_peer_done", " kind=", kind,
                            " id=", id, " stage=", arg.stage(),
                            " ok=", this_ok ? 1 : 0);
  };
  const int n = RunFailoverFanout(
      grpc_to_client_node.size() + owners->size() + 1, [&](auto launch) {
        for (size_t i = 0; i < grpc_to_client_node.size(); ++i) {
          if (!IsComputeFollowerLive(i)) continue;
          auto* client = grpc_to_client_node[i];
          if (client == nullptr) {
            continue;
          }
          launch(call_one, client, "client", static_cast<int>(i), -1,
                 uint64_t{0});
        }
        for (const auto& peer : *owners) {
          if (peer.client == nullptr ||
              !IsComputeNodeExplicitlyLive(peer.owner_node_id)) {
            continue;
          }
          launch(call_one, peer.client, "slot", peer.slot, peer.slot,
                 peer.owner_epoch);
        }
      });
  if (!ok.load(std::memory_order_relaxed)) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica broadcast rpc failed ", err);
    return false;
  }
  thread_safe_print::FaTs("add_replica_broadcast_done", " stage=", arg.stage(),
                          " n=", n);
  return !AddReplicaAborted();
}

bool DBImpl::AddReplicaAborted() const {
  return add_replica_abort_.load(std::memory_order_acquire) ||
         shutting_down_.load(std::memory_order_acquire) ||
         resharding_closing_.load(std::memory_order_acquire);
}

void DBImpl::InterruptAndWaitAddReplica() {
  std::unique_lock lock(replica_control_mu_);
  add_replica_abort_.store(true, std::memory_order_release);
  add_replica_cv_.wait(lock, [this] { return !add_replica_in_progress_; });
}

bool DBImpl::PrepareFileEnvForAddReplica(const AddReplicaArg& arg) {
  const int slot = arg.slot();
  if (!PauseAndDrainReplicaCopiesForSlot(slot)) return false;
  if (auto owner = GetReplicaSlotOwner(slot)) owner->PausePublish(true);
  if (type != kMain || spdk_env_ == nullptr) return true;
  auto& state = slot_copy_state_.at(slot);
  std::lock_guard lock(state.replacement_mu);
  const auto members = spdk_env::SlotReplacementMembers(arg);
  if (AddReplicaAborted() ||
      !spdk_env_->CallFileEnvAddReplica(slot, members, &add_replica_abort_) ||
      AddReplicaAborted()) {
    return false;
  }
  uint64_t storage_generation;
  try {
    storage_generation = spdk_env_->GetStorageSlotGeneration(slot);
  } catch (const std::exception& error) {
    thread_safe_print::ThreadSafePrintLineToAllert(error.what());
    return false;
  }
  SlotCopyState::AllocatorReset reset{storage_generation, std::move(members)};
  if (state.allocator_reset == reset) return true;
  if (!spdk_env_->ResetSlotAllocatorServer(slot)) return false;
  state.allocator_reset = std::move(reset);
  return true;
}

bool DBImpl::RebindAddReplicaLocal(const AddReplicaArg& arg) {
  const int slot = arg.slot();
  auto owner = GetReplicaSlotOwner(slot);
  auto& state = slot_copy_state_.at(slot);
  uint64_t generation;
  try {
    generation = spdk_env_ != nullptr
                     ? spdk_env_->GetStorageSlotGeneration(slot)
                     : SlotRebindGeneration(slot) + 1;
  } catch (const std::exception& error) {
    thread_safe_print::ThreadSafePrintLineToAllert(error.what());
    return false;
  }
  {
    std::lock_guard lock(slot_copy_state_.at(slot).cleanup_mu);
    const auto previous = SlotRebindGeneration(slot);
    if (generation < previous) return false;
    if (generation != previous) state.rebound = false;
    state.rebind_generation.store(generation, std::memory_order_release);
    if (!state.rebound && spdk_env_ != nullptr) {
      thread_safe_print::FaTs("add_replica_rebind_enter", " slot=", slot);
      table_cache_->EvictSlot(slot);
      if (!spdk_env_->RebindDeadStorageSlot(
              static_cast<uint64_t>(slot),
              spdk_env::SlotReplacementMembers(arg))) {
        return false;
      }
      thread_safe_print::FaTs("add_replica_rebind_done", " slot=", slot);
      if (!spdk_env_->ReloadSlotAllocator(static_cast<uint64_t>(slot))) {
        return false;
      }
    }
    state.rebound = true;
  }
  if (owner && owner->storage_generation() != generation) {
    std::lock_guard transition(slot_transition_mu_);
    if (GetReplicaSlotOwner(slot) != owner) return false;
    auto next =
        std::make_shared<ReplicaSlotOwner>(this, slot, owner->owner_epoch());
    next->PausePublish(true);
    const auto opened = next->OpenAndRecover(true);
    if (!opened.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert("rebind replica failed",
                                                     opened.ToString());
      return false;
    }
    owner->Close();
    std::lock_guard lock(owned_slots_mu_);
    retired_replica_slots_.emplace_back(slot, owner);
    replica_slots_.at(slot) = next;
    owner = std::move(next);
  }
  ResumeReplicaCopiesForSlot(slot);
  if (owner && !wait_main_.waiting)
    owner->SetFrozen(false, owner->owner_epoch());
  thread_safe_print::FaTs("add_replica_stage0_done", " slot=", slot);
  return true;
}

bool DBImpl::AddReplicaLocal(const AddReplicaArg& arg) {
  const int slot = arg.slot();
  if (slot_envs_.find(slot) == slot_envs_.end()) return false;
  thread_safe_print::ThreadSafePrintLine(
      "add_replica stage=", arg.stage(), " slot=", slot,
      " members=", arg.members_size(), " type=", static_cast<int>(type));

  if (arg.stage() == kAddReplicaQuiesceStage) {
    if (spdk_env_ != nullptr) {
      for (const auto& member : arg.members()) {
        spdk_env_->AbortIoToStorageIp(member.old_storage_ip());
      }
    }
    if (!PauseAndDrainReplicaCopiesForSlot(slot)) return false;
    if (auto owner = GetReplicaSlotOwner(slot)) owner->PausePublish(true);
    DropPrecreatedSstForSlot(slot);
    return WaitForSlotCompactionIdle(slot,
                                     kAddReplicaSubcompactionQuiesceTimeoutSec);
  }

  if (arg.stage() == 0) {
    return !AddReplicaAborted() && PrepareFileEnvForAddReplica(arg) &&
           !AddReplicaAborted() && RebindAddReplicaLocal(arg) &&
           !AddReplicaAborted();
  }

  const auto owners = SnapshotSlotOwners();
  if (type != kMain) {
    const bool have_slot = std::any_of(
        owners->begin(), owners->end(),
        [slot](const SlotOwnerPeer& peer) { return peer.slot == slot; });
    if (!have_slot) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica slot owner missing", slot);
      return false;
    }
    return true;
  }

  const auto executors = SnapshotExecutorPeers();
  const auto destination = std::find_if(
      executors->begin(), executors->end(), [&](const ComputePeer& peer) {
        return peer.ip == arg.copy_rpc_ip() && peer.port == arg.copy_rpc_port();
      });
  if (destination == executors->end() || AddReplicaAborted()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica owner is not a live compute peer");
    return false;
  }

  ReplicaGcHolds snapshot_holds;
  auto release_gc =
      gsl::finally([&] { ReleaseReplicaGcHolds(std::move(snapshot_holds)); });
  if (spdk_env_ != nullptr && spdk_env_->GetZookeeperClient() != nullptr) {
    const auto attempt =
        next_replica_snapshot_attempt_.fetch_add(1, std::memory_order_relaxed);
    const auto name = VersionBlockGcSlot::SnapshotHoldName(
        LocalProcessIdentity().boot_inc, attempt);
    for (int source : ReplicaCopySourceSlots(slot, source_copy_)) {
      auto gc_slot =
          GetOrCreateGcSlot(spdk_env_->GetPoolIncarnation(source), source);
      if (gc_slot == nullptr) return false;
      const Status admission = gc_slot->AcquireOpHoldAtCurrentFloor(name);
      if (!admission.ok()) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "add_replica GC hold failed", source, admission.ToString());
        return false;
      }
      snapshot_holds.emplace_back(std::move(gc_slot),
                                  std::vector<std::string>{name});
    }
  }

  const uint32_t self = self_compute_id_.load(std::memory_order_relaxed);
  uint32_t target_node_id = destination->node_id;
  high_parallel_client_type* new_copy = destination->client;
  uint64_t new_copy_owner_epoch = 0;
  bool newly_opened = false;
  for (const auto& peer : *owners) {
    if (peer.slot == slot) {
      target_node_id = peer.owner_node_id;
      new_copy = peer.client;
      new_copy_owner_epoch = peer.owner_epoch;
      break;
    }
  }
  if (new_copy_owner_epoch == 0) {
    newly_opened = true;
    std::lock_guard<std::mutex> lock(owned_slots_mu_);
    new_copy_owner_epoch = std::max<uint64_t>(1, fenced_slot_epochs_[slot] + 1);
  }
  if (target_node_id != self && new_copy == nullptr) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica no new copy client");
    return false;
  }

  RpcObjectHandle pin1;
  RpcObjectHandle pin2;
  auto release_pins = gsl::finally([&] {
    UnrefPinnedVersion(pin2);
    UnrefPinnedVersion(pin1);
  });
  bool sync_acquired = false;
  auto release_sync = gsl::finally([&] {
    if (sync_acquired) sync_signal.Notify();
  });
  bool open_attempted = false;
  bool published = false;
  auto fence_opened_slot = gsl::finally([&] {
    if (!open_attempted || published) return;
    TakeoverReplicaSlotArg fence;
    fence.set_slot(slot);
    fence.set_new_owner_node_id(target_node_id);
    fence.set_new_owner_epoch(new_copy_owner_epoch);
    fence.set_fence_only(true);
    TakeoverReplicaSlotReply fenced;
    std::string ferr;
    if (target_node_id == self) {
      HandleTakeoverReplicaSlot(fence, &fenced);
    } else if (IsComputeNodeExplicitlyLive(target_node_id)) {
      FailoverSyncCall(new_copy, &XzxzServiceTest::Stub::TakeoverReplicaSlot,
                       fence, &fenced, &ferr);
    }
  });

  auto send_sync_version = [&](const SyncVersionArg& req, SyncVersionReply* rep,
                               std::string* err) -> bool {
    if (AddReplicaAborted()) return false;
    if (target_node_id == self) {
      auto slot_owner = GetReplicaSlotOwner(slot);
      if (slot_owner == nullptr) {
        if (err != nullptr) *err = "missing local replica slot owner";
        return false;
      }
      slot_owner->HandleSyncVersion(req, rep);
      return true;
    }
    return FailoverSyncCall(new_copy, &XzxzServiceTest::Stub::SyncVersion, req,
                            rep, err);
  };

  if (AddReplicaAborted()) return false;
  if (newly_opened) {
    open_attempted = true;
    if (spdk_env_ != nullptr) {
      spdk_env_->AuthorizeCommittedRetirement(slot, target_node_id);
    }
    TakeoverReplicaSlotArg open_req;
    open_req.set_slot(slot);
    open_req.set_new_owner_node_id(target_node_id);
    open_req.set_new_owner_epoch(new_copy_owner_epoch);
    open_req.set_fence_only(false);
    open_req.set_open_fresh_slot(true);
    TakeoverReplicaSlotReply open_reply;
    std::string open_err;
    if (target_node_id == self) {
      HandleTakeoverReplicaSlot(open_req, &open_reply);
    } else if (!FailoverSyncCall(new_copy,
                                 &XzxzServiceTest::Stub::TakeoverReplicaSlot,
                                 open_req, &open_reply, &open_err)) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica open slot owner failed ", open_err);
      return false;
    }
    if (!open_reply.ok() || open_reply.owner_epoch() != new_copy_owner_epoch) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica open slot owner rejected ", open_reply.error());
      return false;
    }
    if (AddReplicaAborted()) return false;
    if (target_node_id == self) {
      auto slot_owner = GetReplicaSlotOwner(slot);
      if (slot_owner == nullptr) {
        return false;
      }
      slot_owner->SetFrozen(false, new_copy_owner_epoch);
    } else {
      SetStorageFrozenArg unpause;
      unpause.set_frozen(false);
      unpause.set_epoch(
          storage_failover_epoch_.load(std::memory_order_relaxed));
      unpause.set_target_slot(slot);
      unpause.set_for_replica_slot(true);
      unpause.set_owner_epoch(new_copy_owner_epoch);
      SetStorageFrozenReply unpause_reply;
      std::string unpause_err;
      if (!FailoverSyncCall(new_copy, &XzxzServiceTest::Stub::SetStorageFrozen,
                            unpause, &unpause_reply, &unpause_err) ||
          !unpause_reply.error().empty()) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "add_replica unpause slot owner failed ",
            unpause_reply.error().empty() ? unpause_err
                                          : unpause_reply.error());
        return false;
      }
    }
  }

  if (AddReplicaAborted()) return false;
  FileSetAndMeta meta1;
  {
    thread_safe_print::FaTs("add_replica_get_fileset_enter");
    std::lock_guard gate(install_gate_);
    MutexLock lock(&mutex_);
    if (!CoverManifestLocked().ok()) return false;
    meta1 = versions_->GetAllFilesMeta();
    size_t nfiles = 0;
    for (const auto& level_files : meta1.fileset) {
      nfiles += level_files.size();
    }
    thread_safe_print::FaTs("add_replica_get_fileset_done",
                            " levels=", meta1.fileset.size(),
                            " files=", nfiles);
  }
  pin1 = meta1.remote_version;

  const auto sync_replica_files = [&](SyncVersionArg* request, uint64_t epoch) {
    if (AddReplicaAborted()) return false;
    if (epoch == 0) {
      MutexLock lock(&mutex_);
      EnsureOrderedOutboxLocked(ordered_outbox_copy_);
      epoch = ordered_outbox_copy_->Epoch();
    }
    request->mutable_ordered_edit()->set_epoch(epoch);
    my_signal::MySignal done;
    auto* wait = new CopySyncWait;
    wait->pending_slots.emplace(slot, new_copy_owner_epoch);
    wait->skip_pipeline = true;
    wait->extra_done = &done;
    const RpcObjectHandle handle =
        rpc_objects_.Register(wait, RpcObjectKind::kCopySync);
    RpcObjectHandleToPb(handle, request->mutable_copy_sync());
    request->set_source_copy(source_copy_);
    request->set_target_slot(slot);
    request->set_owner_epoch(new_copy_owner_epoch);
    request->set_replica_snapshot(true);
    SyncVersionReply reply;
    std::string error;
    bool ok = false;
    if (send_sync_version(*request, &reply, &error) &&
        reply.owner_epoch() == new_copy_owner_epoch) {
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(180);
      while (!AddReplicaAborted() &&
             std::chrono::steady_clock::now() < deadline) {
        if (done.WaitForMs(20)) {
          ok = !done.Failed();
          break;
        }
      }
    }
    if (!ok) {
      MutexLock lock(&mutex_);
      delete static_cast<CopySyncWait*>(
          rpc_objects_.Take(handle, RpcObjectKind::kCopySync));
    }
    return ok;
  };

  std::set<std::pair<int, uint64_t>> copied_files;
  SyncVersionArg snap;
  OrderedVersionEdit oe;
  oe.edit_id = 0;
  oe.prev_edit_id = 0;
  oe.payload.gc_meta = meta1.gc_meta;
  const int nlevels = static_cast<int>(meta1.fileset.size());
  for (int i = 0; i < nlevels; ++i) {
    for (const auto& file : meta1.fileset[i]) {
      oe.payload.new_files_.emplace_back(i, file);
      copied_files.emplace(i, file.number);
    }
  }
  OrderedVersionEditToPb(oe, snap.mutable_ordered_edit());
  thread_safe_print::ThreadSafePrintLine(
      "add_replica snapshot_sync_start files=", oe.payload.new_files_.size(),
      " source_copy=", source_copy_);
  thread_safe_print::FaTs("add_replica_snapshot_sync_enter",
                          " files=", oe.payload.new_files_.size());
  const bool snapshot_ok = sync_replica_files(&snap, 0);
  if (snapshot_ok) UnrefPinnedVersion(std::exchange(pin1, {}));
  thread_safe_print::FaTs("add_replica_snapshot_sync_done",
                          " ok=", snapshot_ok ? 1 : 0);
  thread_safe_print::ThreadSafePrintLine("add_replica snapshot_sync_done ok=",
                                         snapshot_ok ? 1 : 0);
  if (!snapshot_ok || AddReplicaAborted()) return false;

  while (!AddReplicaAborted() && !sync_acquired) {
    sync_acquired = sync_signal.WaitForMs(20);
  }
  if (AddReplicaAborted()) return false;

  std::unique_lock install_cutpoint(install_gate_);
  if (AddReplicaAborted()) return false;
  uint64_t adopt_wm;
  uint64_t outbox_epoch;
  FileSetAndMeta meta2;
  {
    MutexLock lock(&mutex_);
    EnsureOrderedOutboxLocked(ordered_outbox_copy_);
    if (!CoverManifestLocked().ok()) return false;
    adopt_wm = ordered_outbox_copy_->NextEditId() - 1;
    outbox_epoch = ordered_outbox_copy_->Epoch();
    meta2 = versions_->GetAllFilesMeta();
    pin2 = meta2.remote_version;
  }
  if (AddReplicaAborted()) return false;
  VersionEditLight leftover;
  leftover.gc_meta = meta2.gc_meta;
  std::set<std::pair<int, uint64_t>> live2;
  for (int level = 0; level < static_cast<int>(meta2.fileset.size()); ++level) {
    for (const auto& file : meta2.fileset[level]) {
      const auto key = std::make_pair(level, file.number);
      live2.insert(key);
      if (!copied_files.contains(key)) {
        leftover.new_files_.emplace_back(level, file);
      }
    }
  }
  for (const auto& key : copied_files) {
    if (!live2.contains(key)) {
      leftover.deleted_files_.insert(key);
    }
  }
  thread_safe_print::FaTs("add_replica_leftover_net",
                          " new=", leftover.new_files_.size(),
                          " del=", leftover.deleted_files_.size());
  bool catchup_ok = true;
  if (!leftover.new_files_.empty() || !leftover.deleted_files_.empty()) {
    thread_safe_print::FaTs(
        "add_replica_catchup_enter", " new=", leftover.new_files_.size(),
        " del=", leftover.deleted_files_.size(), " dest_slot=", slot);
    SyncVersionArg carg;
    OrderedVersionEdit catchup;
    catchup.edit_id = 0;
    catchup.prev_edit_id = 0;
    catchup.payload = leftover;
    OrderedVersionEditToPb(catchup, carg.mutable_ordered_edit());
    catchup_ok = sync_replica_files(&carg, outbox_epoch);
    thread_safe_print::FaTs("add_replica_catchup_done",
                            " new=", leftover.new_files_.size(),
                            " dest_slot=", slot, " ok=", catchup_ok ? 1 : 0);
  }
  if (!catchup_ok || AddReplicaAborted()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica catchup copy_files failed");
    return false;
  }
  if (adopt_wm > 0) {
    thread_safe_print::FaTs("add_replica_adopt_wm_enter", " wm=", adopt_wm);
    SyncVersionArg adopt;
    adopt.set_adopt_watermark(adopt_wm);
    adopt.mutable_ordered_edit()->set_epoch(outbox_epoch);
    adopt.set_target_slot(slot);
    adopt.set_owner_epoch(new_copy_owner_epoch);
    SyncVersionReply adopted;
    std::string error;
    if (!send_sync_version(adopt, &adopted, &error) ||
        adopted.owner_epoch() != new_copy_owner_epoch ||
        adopted.applied_watermark() != adopt_wm) {
      return false;
    }
    thread_safe_print::FaTs("add_replica_adopt_wm_done", " wm=", adopt_wm);
  }

  if (AddReplicaAborted()) return false;
  if (newly_opened) {
    auto update = ReplicaTopologyUpdate();
    update.set_config_epoch(update.config_epoch() + 1);
    update.add_slot_ids(slot);
    update.add_slot_owner_node_ids(target_node_id);
    update.add_slot_owner_epochs(new_copy_owner_epoch);
    std::vector<StagedAddL0Obligation> released;
    {
      std::lock_guard control(replica_control_mu_);
      if (AddReplicaAborted() || !IsComputeNodeExplicitlyLive(target_node_id))
        return false;
      const Status local = UpdateReplicaTopologyLocal(update);
      if (!local.ok()) return false;
      MutexLock lock(&mutex_);
      AcknowledgeCopyWatermarkLocked(slot, adopt_wm, &released);
      if (owners->empty()) {
        new_files_unitl_last_sync.clear();
        deleted_files_until_last_sync.clear();
        ha_failover_scale_.SetStagedCompactionFiles(0);
        copy_sync_staged_.store(false, std::memory_order_relaxed);
      }
      published = true;
    }
    install_cutpoint.unlock();
    ReleaseStagedAddL0(std::move(released));
    const Status broadcast = BroadcastReplicaTopology(update);
    if (!broadcast.ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica broadcast topology failed ", broadcast.ToString());
      return false;
    }
  }

  thread_safe_print::ThreadSafePrintLine("add_replica sync_done");
  thread_safe_print::FaTs("add_replica_sync_done");
  return true;
}

}  // namespace leveldb
