// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/db_impl_internal.h"
#include "db/dbformat.h"
#include "db/shard_ranges.h"
#include "db/test_defines.h"
#include "db/version_edit.h"
#include "db/version_set.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/status.h"
#include "mytest/my_config.h"
#include "thread_safe_printx.h"
#include "util/mutexlock.h"
#include "xzxz.grpc.pb.h"
#include "xzxz.pb.h"
#include "xzxz_grpc_client.h"
#include "xzxz_grpc_server.h"
#include "xz_grpc_retry.h"
#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <cstddef>
#include <cstdint>
#include <gsl/assert>
#include <gsl/gsl>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace leveldb {
using namespace db_impl_detail;

ShardRoutingDelta ShardRouteEntry::RoutingDelta() const {
  ShardRoutingDelta delta;
  delta.set_shard_epoch(shard_epoch);
  delta.set_min_key_include(min_user_key_include);
  delta.set_max_key_not_include(max_user_key_not_include);
  return delta;
}

bool ActiveRangeMap::HasValidRanges() const {
  return ValidShardRanges(entries);
}

void ActiveRangeMap::BuildHandoffSources(const std::vector<Entry>& previous,
                                         size_t first, size_t last,
                                         std::optional<uint32_t> removed) {
  last = std::min(last, entries.size());
  for (size_t i = first; i < last; ++i) entries[i].handoff_sources.clear();
  size_t old = first;
  size_t next = first;
  while (old < previous.size() && next < last) {
    const auto& source = previous[old];
    auto& target = entries[next];
    const auto& old_end = source.max_user_key_not_include;
    const auto& new_end = target.max_user_key_not_include;
    const bool old_first =
        !old_end.empty() && (new_end.empty() || old_end < new_end);
    const bool new_first =
        !new_end.empty() && (old_end.empty() || new_end < old_end);
    if (source.physical_node_id != target.physical_node_id &&
        source.physical_node_id != removed) {
      const auto& lower =
          std::max(source.min_user_key_include, target.min_user_key_include);
      const auto& upper = new_first ? new_end : old_end;
      target.handoff_sources.push_back(
          {source.physical_node_id, source.boot_inc, source.shard_epoch, lower,
           upper, previous_generation_ceiling, source.node_index});
    }
    if (!new_first) ++old;
    if (!old_first) ++next;
  }
}

void OwnerSequenceHistory::Publish(const ActiveRangeMap& map) {
  for (const auto& entry : map.entries) {
    if (entry.writer_generation != map.generation) continue;
    auto& floor = inherited_sequence_floor[entry.physical_node_id];
    floor = std::max(floor, map.previous_generation_ceiling);
  }
}

uint64_t OwnerSequenceHistory::TakeoverFloor(uint32_t dead,
                                             uint64_t recovered) const {
  const auto inherited = inherited_sequence_floor.find(dead);
  const auto installed = max_installed_sequence.find(dead);
  if (inherited != inherited_sequence_floor.end())
    recovered = std::max(recovered, inherited->second);
  if (installed != max_installed_sequence.end())
    recovered = std::max(recovered, installed->second);
  return recovered;
}

std::optional<Status> ReadMainAuthority(const MainAuthorityRecord& authority,
                                        bool frozen,
                                        const GetMainAuthorityArg& request,
                                        GetMainAuthorityReply* reply) {
  if (frozen || authority.state != MainAuthorityState::kReady ||
      !authority.main_boot_inc ||
      authority.authority_epoch < request.min_authority_epoch() ||
      (request.has_wait_old_node_id() &&
       request.wait_old_node_id() == authority.main_node_id &&
       request.wait_old_boot_inc() == authority.main_boot_inc)) {
    if (request.wait_ready()) return std::nullopt;
    return Status::UnavailableView("main is not ready");
  }
  reply->set_ready(true);
  reply->set_authority_epoch(authority.authority_epoch);
  reply->set_main_node_id(authority.main_node_id);
  reply->set_main_boot_inc(authority.main_boot_inc);
  reply->set_main_rpc_endpoint(authority.main_rpc_endpoint);
  return Status::OK();
}

std::optional<Status> ActiveRangeMap::WaitForDeadNode(
    const GetRoutingTableArg& request) const {
  if (request.has_wait_dead_node_id()) {
    const auto* peer = FindNode(request.wait_dead_node_id());
    if (peer && peer->boot_inc == request.wait_dead_boot_inc())
      return std::nullopt;
  }
  return Status::OK();
}

template <class Route>
static void CopyHandoffSources(const ShardRouteEntry& entry, Route* route) {
  for (const auto& source : entry.handoff_sources) {
    auto* handoff = route->add_handoff_sources();
    handoff->set_source_node_id(source.source_node_id);
    handoff->set_source_boot_inc(source.source_boot_inc);
    handoff->set_old_shard_epoch(source.old_shard_epoch);
    handoff->set_min_key_include(source.min_key_include);
    handoff->set_max_key_not_include(source.max_key_not_include);
    handoff->set_cutoff_seq(source.cutoff_seq);
  }
}

RoutingTable ActiveRangeMap::ToProto() const {
  RoutingTable table;
  table.set_membership_epoch(membership_epoch);
  table.set_routing_commit_version(routing_commit_version);
  for (const auto& entry : entries) {
    auto* route = table.add_entries();
    route->set_node_id(entry.physical_node_id);
    route->set_boot_inc(entry.boot_inc);
    route->set_rpc_endpoint(entry.rpc_endpoint);
    route->set_min_key_include(entry.min_user_key_include);
    route->set_max_key_not_include(entry.max_user_key_not_include);
    route->set_shard_epoch(entry.shard_epoch);
    CopyHandoffSources(entry, route);
  }
  return table;
}

const ActiveRangeMap::Entry* ActiveRangeMap::FindNode(uint32_t node_id) const {
  const auto found = std::find_if(
      entries.begin(), entries.end(),
      [&](const Entry& entry) { return entry.physical_node_id == node_id; });
  return found == entries.end() ? nullptr : &*found;
}

bool AllocateShardEpoch(uint64_t current, uint64_t* last_allocated,
                        uint64_t* target) {
  *last_allocated = std::max(current, *last_allocated);
  if (*last_allocated == UINT64_MAX) return false;
  *target = ++*last_allocated;
  return true;
}

ActiveRangeMap ActiveRangeMap::BuildAfterNodeRemoval(
    uint32_t dead_node_id, uint64_t new_generation,
    uint64_t new_ceiling) const {
  ActiveRangeMap next{new_generation, new_ceiling, entries,
                      routing_commit_version, membership_epoch};
  auto& survivors = next.entries;
  const auto dead =
      std::find_if(survivors.begin(), survivors.end(), [&](const Entry& entry) {
        return entry.physical_node_id == dead_node_id;
      });
  assert(dead != survivors.end() && survivors.size() > 1);
  if (dead == survivors.begin()) {
    std::next(dead)->min_user_key_include = dead->min_user_key_include;
  } else {
    std::prev(dead)->max_user_key_not_include = dead->max_user_key_not_include;
  }
  survivors.erase(dead);
  for (auto& survivor : survivors) {
    std::erase_if(survivor.handoff_sources, [dead_node_id](const auto& source) {
      return source.source_node_id == dead_node_id;
    });
  }
  return next;
}

bool ActiveRangeMap::FinishShard(uint32_t node, uint64_t epoch) {
  for (auto& entry : entries) {
    if (entry.physical_node_id != node || entry.shard_epoch != epoch ||
        entry.handoff_sources.empty())
      continue;
    entry.handoff_sources.clear();
    return true;
  }
  return false;
}

void ActiveRangeMap::ApplyWindow(const ActiveRangeMap& delta,
                                 std::optional<uint32_t> removed) {
  if (removed) {
    std::erase_if(entries, [&](const Entry& e) {
      return e.physical_node_id == *removed;
    });
  }
  for (auto& entry : entries) {
    const auto* update = delta.FindNode(entry.physical_node_id);
    if (update && update->writer_generation == delta.generation)
      entry = *update;
  }
  generation = std::max(generation, delta.generation);
  previous_generation_ceiling =
      std::max(previous_generation_ceiling, delta.previous_generation_ceiling);
}

bool ActiveRangeMap::Reconcile(const RoutingTable& table) {
  if (table.membership_epoch() < membership_epoch) return false;
  auto merged = *this;
  const bool newer = table.membership_epoch() > membership_epoch ||
                     table.routing_commit_version() > routing_commit_version;
  bool changed = newer;
  if (newer) {
    merged.membership_epoch = table.membership_epoch();
    merged.routing_commit_version =
        std::max(routing_commit_version, table.routing_commit_version());
    merged.entries.clear();
  }
  for (const auto& route : table.entries()) {
    const auto* old = FindNode(route.node_id());
    if (!old || old->boot_inc != route.boot_inc()) {
      if (newer) return false;
      continue;
    }
    auto& entry = newer ? merged.entries.emplace_back(*old)
                        : merged.entries[old - entries.data()];
    if (route.shard_epoch() == old->shard_epoch) {
      if (route.handoff_sources().empty() && !entry.handoff_sources.empty()) {
        entry.handoff_sources.clear();
        changed = true;
      }
      continue;
    }
    if (route.shard_epoch() < old->shard_epoch) continue;
    changed = true;
    entry.min_user_key_include = route.min_key_include();
    entry.max_user_key_not_include = route.max_key_not_include();
    entry.shard_epoch = route.shard_epoch();
    entry.handoff_sources.clear();
    for (const auto& source : route.handoff_sources()) {
      const auto* owner = FindNode(source.source_node_id());
      if (!owner || owner->boot_inc != source.source_boot_inc()) return false;
      entry.handoff_sources.push_back(
          {source.source_node_id(), source.source_boot_inc(),
           source.old_shard_epoch(), source.min_key_include(),
           source.max_key_not_include(), source.cutoff_seq(),
           owner->node_index});
    }
  }
  if (!changed || !merged.HasValidRanges()) return false;
  *this = std::move(merged);
  return true;
}

std::shared_ptr<const ActiveRangeMap> RoutingCache::Load() const {
  struct Cache {
    uint64_t id = 0;
    uint64_t revision = 0;
    std::shared_ptr<const ActiveRangeMap> map;
  };
  thread_local Cache cache;
  const auto revision = local_revision_.load(std::memory_order_acquire);
  if (cache.id != id_ || cache.revision != revision) {
    cache = {id_, revision,
             std::atomic_load_explicit(&map_, std::memory_order_acquire)};
  }
  return cache.map;
}

void RoutingCache::Store(std::shared_ptr<const ActiveRangeMap> map) {
  assert(map->HasValidRanges());
  std::atomic_store_explicit(&map_, std::move(map), std::memory_order_release);
  local_revision_.fetch_add(1, std::memory_order_release);
}

static bool ValidRouteWait(const RouteWait& wait) {
  if (!wait.has_authority_epoch() || !wait.has_membership_epoch() ||
      !wait.has_observed_routing_version() || !wait.has_owner_node_id() ||
      !wait.has_owner_boot_inc() || !wait.owner_boot_inc() ||
      !wait.has_observed_shard_epoch())
    return false;
  if (wait.has_min_shard_epoch()) {
    return wait.min_shard_epoch() > wait.observed_shard_epoch() &&
           (!wait.has_target_generation() || wait.target_generation() != 0);
  }
  if (!wait.has_retired_source() || wait.has_target_generation()) return false;
  const auto& source = wait.retired_source();
  return source.source_boot_inc() &&
         source.source_node_id() != wait.owner_node_id() &&
         (source.max_key_not_include().empty() ||
          source.min_key_include() < source.max_key_not_include());
}

static bool ConfirmedCancel(const RouteWait& wait, const ShardRouteEntry& owner,
                            const RoutingCheckpoint& checkpoint) {
  if (owner.shard_epoch != wait.observed_shard_epoch() ||
      !checkpoint.IsWindowCovered(wait.target_generation()))
    return false;
  const auto issued =
      checkpoint.owner_max_issued_epoch.find(owner.physical_node_id);
  if (issued == checkpoint.owner_max_issued_epoch.end() ||
      issued->second < wait.min_shard_epoch())
    return false;
  return std::any_of(
      checkpoint.entries.begin(), checkpoint.entries.end(),
      [&](const auto& entry) {
        return entry.physical_node_id == owner.physical_node_id &&
               entry.boot_inc == owner.boot_inc &&
               entry.shard_epoch == owner.shard_epoch &&
               entry.min_user_key_include == owner.min_user_key_include &&
               entry.max_user_key_not_include == owner.max_user_key_not_include;
      });
}

static bool RouteReady(const RouteWait& wait, const ActiveRangeMap& map,
                       const RoutingCache::WaitState& state,
                       const RoutingCheckpoint* checkpoint,
                       std::optional<uint64_t>* cancelled) {
  if (map.membership_epoch < wait.membership_epoch() ||
      (map.membership_epoch == wait.membership_epoch() &&
       map.routing_commit_version < wait.observed_routing_version()))
    return false;
  const auto* owner = map.FindNode(wait.owner_node_id());
  if (owner && !state.live(owner->physical_node_id, owner->boot_inc))
    return false;
  if (wait.has_retired_source()) {
    const auto& source = wait.retired_source();
    const auto* peer = map.FindNode(source.source_node_id());
    if (peer && !state.live(peer->physical_node_id, peer->boot_inc))
      return false;
    if ((!peer || peer->boot_inc != source.source_boot_inc()) &&
        !map.HasValidRanges())
      return false;
    if (!owner || owner->boot_inc != wait.owner_boot_inc()) return true;
    return std::none_of(
        owner->handoff_sources.begin(), owner->handoff_sources.end(),
        [&](const auto& entry) {
          return entry.source_node_id == source.source_node_id() &&
                 entry.source_boot_inc == source.source_boot_inc() &&
                 entry.old_shard_epoch == source.old_shard_epoch() &&
                 entry.min_key_include == source.min_key_include() &&
                 entry.max_key_not_include == source.max_key_not_include() &&
                 entry.cutoff_seq == source.cutoff_seq();
        });
  }
  if (!owner || owner->boot_inc != wait.owner_boot_inc() ||
      owner->shard_epoch >= wait.min_shard_epoch())
    return true;
  if (!checkpoint || !ConfirmedCancel(wait, *owner, *checkpoint)) return false;
  *cancelled = wait.target_generation();
  return true;
}

DeferredDbWaiters::Waiter RoutingCache::RoutingTableWaiter(
    const GetRoutingTableArg& request, GetRoutingTableReply* reply,
    XzGrpcDeferredCompletion completion, DeferredDbWaiters::Deadline deadline,
    WaitState state) const {
  struct Result {
    std::shared_ptr<const ActiveRangeMap> map;
    std::optional<uint64_t> authority;
    std::optional<uint64_t> cancelled;
  };
  auto result = std::make_shared<Result>();
  auto finish = std::make_shared<DeferredDbRpc>(
      std::move(completion), [result, reply](const Status& status) {
        if (result->authority) reply->set_authority_epoch(*result->authority);
        if (status.ok()) {
          if (result->cancelled)
            reply->set_cancelled_generation(*result->cancelled);
          *reply->mutable_table() = result->map->ToProto();
        }
        reply->set_status(status.Encode());
      });
  const auto limit =
      std::chrono::seconds(request.has_wait_dead_node_id() ? 120 : 5);
  return {
      .poll_locked = [this, &request, result,
                      state = std::move(state)]() -> std::optional<Status> {
        const bool dead = request.has_wait_dead_node_id();
        if (dead != request.has_wait_dead_boot_inc() ||
            (dead && !request.wait_dead_boot_inc()) ||
            (request.has_wait_route() &&
             (dead || !ValidRouteWait(request.wait_route()))))
          return Status::InvalidArgument("invalid routing wait");
        const bool conditional = dead || request.has_wait_route();
        if (conditional &&
            (state.waiting || state.frozen || !state.authority.main_boot_inc ||
             state.authority.state != MainAuthorityState::kReady))
          return std::nullopt;
        std::shared_ptr<const RoutingCheckpointTracker> checkpoint;
        if (request.has_wait_route()) {
          const auto& wait = request.wait_route();
          if (state.authority.authority_epoch != wait.authority_epoch()) {
            result->authority = state.authority.authority_epoch;
            return Status::UnavailableView("routing authority changed");
          }
          if (wait.has_target_generation())
            checkpoint = std::atomic_load(&state.checkpoint);
        }
        auto map = Load();
        if (!map) return Status::UnavailableView("routing is not initialized");
        if (request.has_wait_route()) {
          if (!RouteReady(request.wait_route(), *map, state, checkpoint.get(),
                          &result->cancelled))
            return std::nullopt;
        } else if (!map->WaitForDeadNode(request)) {
          return std::nullopt;
        }
        if (conditional) result->authority = state.authority.authority_epoch;
        result->map = std::move(map);
        return Status::OK();
      },
      .complete = [finish](const Status& status) { finish->Complete(status); },
      .deadline = std::min(deadline, std::chrono::steady_clock::now() + limit),
      .external = true};
}

std::shared_ptr<const ActiveRangeMap> DBImpl::SnapshotActiveRangeMap() const {
  return routing_cache_.Load();
}

void DBImpl::PublishActiveRangeMap(std::shared_ptr<const ActiveRangeMap> map) {
  std::lock_guard lock(sample_mu_);
  reshard_planner_.samples.Publish(SnapshotActiveRangeMap().get(), *map);
  routing_cache_.Store(std::move(map));
}

void DBImpl::CommitActiveRangeMap(const std::shared_ptr<ActiveRangeMap>& map) {
  map->routing_commit_version =
      std::max(map->routing_commit_version,
               SnapshotActiveRangeMap()->routing_commit_version + 1);
  map->membership_epoch = std::max(
      map->membership_epoch, membership_epoch_.load(std::memory_order_acquire));
  PublishActiveRangeMap(map);
}

void DBImpl::NotifyRoutingWaiters() {
  MutexLock lock(&mutex_);
  background_work_finished_signal_.SignalAll();
}

static uint64_t SteadyClockNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

static uint64_t RealtimeClockNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

Status DBImpl::FinishAndRetireShardEpoch(
    const FinishAndRetireShardEpochArg& request) {
  const auto generation = request.generation();
  std::shared_ptr<WriterContext> retired;
  {
    MutexLock lock(&mutex_);
    const auto current = CurrentWriterContext();
    if (current->generation != generation || !current->shard ||
        current->shard->shard_epoch() != request.shard_epoch()) {
      return Status::InvalidArgument("wrong writer generation for retirement");
    }
    const auto applied =
        type == kMain
            ? last_completed_client_edit_id_
            : (ordered_stream_ ? ordered_stream_->AppliedWatermark() : 0);
    if (applied < request.handoff_edit_id()) {
      return Status::UnavailableView("handoff edits are not installed");
    }
    if (history_shard_) {
      retired = RetireSealedWriterLocked();
      if (!retired)
        return Status::IOError("sealed writer is not ready for retirement");
      history_shard_.reset();
      history_cutoff_ = 0;
    }
    PrunePublishRecords(retained_publish_records_, request);
    covered_handoff_edit_id_ = request.handoff_edit_id();
    InstallSuperVersionLocked(versions_->current());
  }
  if (retired) StopDispatchedWriteLane(*retired);
  return Status::OK();
}

template <class Start, class Local>
Status DBImpl::RunWriterGenerationPhaseOnSurvivors(
    const ActiveRangeMap& map, Start start, Local local, bool await_retirement,
    const std::atomic<bool>* paused, ActiveReshardWindow* publishing) {
  std::vector<std::pair<
      uint32_t, std::invoke_result_t<Start, const ActiveRangeMap::Entry&>>>
      calls;
  const auto main_id = versions_->self_node_id_.load();
  for (const auto& entry : map.entries) {
    if (entry.writer_generation == map.generation &&
        entry.physical_node_id != main_id &&
        IsComputeNodeExplicitlyLive(entry.physical_node_id)) {
      calls.emplace_back(entry.physical_node_id, start(entry));
    }
  }
  const auto* main = map.FindNode(main_id);
  Status result;
  if (!publishing && main && main->writer_generation == map.generation)
    result = local(*main);
  for (auto& entry : calls) {
    const auto node = entry.first;
    auto& call = entry.second;
    if (paused) {
      while (!call->IsDone() && !paused->load()) std::this_thread::yield();
      if (!call->IsDone()) call->TryCancel();
    }
    call->Wait();
    if (paused && paused->load()) continue;
    const auto& rpc = *call->GetStatus();
    if (publishing && !rpc.ok()) publishing->publish_uncertain = true;
    if (await_retirement && !rpc.ok() && IsComputeNodeExplicitlyLive(node)) {
      std::unique_lock lock(membership_live_mu_);
      client_liveness_cv_.wait_for(lock, kXzGrpcDefaultTimeout, [&] {
        return !explicit_live_followers_.contains(node);
      });
    }
    const auto status =
        rpc.ok()
            ? Status::Decode(call->GetReplyConstRef().status())
            : Status::Aborted("writer generation RPC", rpc.error_message());
    if (publishing && status.ok())
      publishing->has_survivor_publish_record = true;
    if (!IsComputeNodeExplicitlyLive(node)) continue;
    if (!status.ok() && (result.ok() || result.IsNoSpace())) result = status;
  }
  return result;
}

Status ActiveReshardWindow::BuildRecord(const ActiveRangeMap& base,
                                        const WalRetentionByOwner& pins) {
  record.Clear();
  record.set_window_id(map.generation);
  record.set_global_cutoff(map.previous_generation_ceiling);
  record.set_membership_epoch(map.membership_epoch);
  record.set_routing_commit_version(map.routing_commit_version);
  if (removed) {
    record.set_has_removed_node(true);
    record.set_removed_node_id(*removed);
  }
  for (const auto& e : map.entries) {
    if (e.writer_generation != map.generation) continue;
    const auto& old = *base.FindNode(e.physical_node_id);
    const auto pin = pins.find(e.physical_node_id);
    if (pin == pins.end() || pin->second.target_epoch != e.shard_epoch)
      return Status::Aborted("missing publication WAL pin");
    auto* participant = record.add_participants();
    participant->set_physical_node_id(e.physical_node_id);
    participant->set_boot_inc(e.boot_inc);
    participant->set_old_shard_epoch(old.shard_epoch);
    participant->set_new_shard_epoch(e.shard_epoch);
    participant->set_old_min_key(old.min_user_key_include);
    participant->set_old_max_key(old.max_user_key_not_include);
    participant->set_new_min_key(e.min_user_key_include);
    participant->set_new_max_key(e.max_user_key_not_include);
    CopyHandoffSources(e, participant);
    participant->set_wal_retention_target_epoch(pin->second.target_epoch);
    participant->set_wal_retention_storage_epoch(
        pin->second.storage_failover_epoch);
    participant->set_wal_retention_freeze_transition(
        pin->second.storage_freeze_transition_id);
  }
  return Status::OK();
}

void ActiveReshardWindow::ReleasePins(WalRetentionByOwner& pins) const {
  for (const auto& entry : map.entries) {
    if (entry.writer_generation != map.generation) continue;
    const auto pin = pins.find(entry.physical_node_id);
    if (pin != pins.end() && pin->second.target_epoch == entry.shard_epoch) {
      const auto expected = pin->second;
      ReleaseWalRetention(pins, entry.physical_node_id, expected);
    }
  }
}

Status DBImpl::StoreCheckpoint(std::shared_ptr<RoutingCheckpointTracker> next) {
  std::lock_guard lock(main_authority_mu_);
  auto status = spdk_env_->GetZookeeperClient()->WriteRoutingCheckpoint(
      *next, main_authority_version_, &checkpoint_version_);
  if (status.ok()) {
    std::shared_ptr<const RoutingCheckpointTracker> durable = std::move(next);
    std::atomic_store(&persisted_checkpoint_, std::move(durable));
  }
  return status;
}

Status ActiveReshardWindow::MergeCheckpoint(
    RoutingCheckpointTracker& checkpoint, bool cancelled) const {
  // The active map can contain other unfinished windows. Merge only our delta.
  if (!cancelled) {
    ActiveRangeMap settled;
    settled.entries = checkpoint.entries;
    settled.ApplyWindow(map, removed);
    for (auto& entry : settled.entries) entry.handoff_sources.clear();
    if (!settled.HasValidRanges())
      return Status::Corruption("invalid settled routing");
    for (const auto& e : map.entries) {
      if (e.writer_generation != map.generation) continue;
      auto& floor = checkpoint.inherited_sequence_floor[e.physical_node_id];
      floor = std::max(floor, map.previous_generation_ceiling);
    }
    checkpoint.entries = std::move(settled.entries);
    checkpoint.routing_commit_version =
        std::max(map.routing_commit_version, checkpoint.routing_commit_version);
  }
  // Sole-main takeover persists ownership before exposure, coverage only at
  // Finish.
  if (cancelled || retired) checkpoint.MarkWindowSettled(map.generation);
  return Status::OK();
}

Status AdjudicateWindows(RoutingCheckpointTracker& checkpoint,
                         const PublishRecords& records,
                         ProcessIdentity old_main,
                         const MainAuthorityRecord& replacement,
                         ActiveRangeMap& routing, WalRetentionByOwner& pins) {
  routing.entries = checkpoint.entries;
  routing.membership_epoch = checkpoint.membership_epoch;
  if (!routing.HasValidRanges())
    return Status::Corruption("invalid takeover routing");
  std::map<uint64_t, const WindowPublishRecordPb*> ordered;
  for (const auto& [id, record] : records) {
    if (checkpoint.IsWindowCovered(id)) continue;
    if (id != record.window_id() || !record.routing_commit_version() ||
        record.participants().empty() ||
        !ordered.emplace(record.routing_commit_version(), &record).second)
      return Status::Corruption("conflicting window decisions");
  }
  for (auto [version, record] : ordered) {
    ActiveReshardWindow window;
    auto& delta = window.map;
    delta.generation = record->window_id();
    delta.routing_commit_version = version;
    delta.previous_generation_ceiling = record->global_cutoff();
    if (record->has_removed_node()) window.removed = record->removed_node_id();
    const auto* main = routing.FindNode(old_main.physical_node_id);
    const bool replay_main = main &&
                             main->writer_generation == delta.generation &&
                             version <= checkpoint.routing_commit_version;
    const auto participant_route = [&](uint32_t id) {
      const auto* route = routing.FindNode(id);
      return !route && replay_main ? main : route;
    };
    for (const auto& p : record->participants()) {
      const auto* old = participant_route(p.physical_node_id());
      if (!old) return Status::Corruption("unknown takeover participant");
      const auto id = old->physical_node_id;
      const bool same_process =
          id == p.physical_node_id() && old->boot_inc == p.boot_inc();
      const bool replay = version <= checkpoint.routing_commit_version &&
                          old->writer_generation == delta.generation &&
                          old->shard_epoch == p.new_shard_epoch() &&
                          old->min_user_key_include == p.new_min_key() &&
                          old->max_user_key_not_include == p.new_max_key() &&
                          (same_process || old == main);
      const bool original = same_process &&
                            old->shard_epoch == p.old_shard_epoch() &&
                            old->min_user_key_include == p.old_min_key() &&
                            old->max_user_key_not_include == p.old_max_key();
      if ((!original && !replay) ||
          p.new_shard_epoch() <= p.old_shard_epoch() ||
          p.wal_retention_target_epoch() != p.new_shard_epoch() ||
          pins.contains(id))
        return Status::Corruption("invalid takeover participant");
      auto& entry = delta.entries.emplace_back(*old);
      entry.writer_generation = delta.generation;
      entry.shard_epoch = p.new_shard_epoch();
      entry.min_user_key_include = p.new_min_key();
      entry.max_user_key_not_include = p.new_max_key();
      for (const auto& source : p.handoff_sources()) {
        const auto* from = routing.FindNode(source.source_node_id());
        if (replay_main && (!from || from == main)) {
          const auto prior = std::find_if(
              record->participants().begin(), record->participants().end(),
              [&](const auto& p) {
                return p.physical_node_id() == source.source_node_id() &&
                       p.boot_inc() == source.source_boot_inc() &&
                       p.old_shard_epoch() == source.old_shard_epoch() &&
                       p.new_shard_epoch() == main->shard_epoch &&
                       p.new_min_key() == main->min_user_key_include &&
                       p.new_max_key() == main->max_user_key_not_include;
              });
          if (prior == record->participants().end())
            return Status::Corruption("unknown previous main handoff");
          continue;
        }
        if (!from || from->boot_inc != source.source_boot_inc())
          return Status::Corruption("unknown handoff source");
        entry.handoff_sources.push_back(
            {source.source_node_id(), source.source_boot_inc(),
             source.old_shard_epoch(), source.min_key_include(),
             source.max_key_not_include(), source.cutoff_seq(),
             from->node_index});
      }
      pins[id] = {p.wal_retention_target_epoch(),
                  p.wal_retention_storage_epoch(),
                  p.wal_retention_freeze_transition()};
      auto& issued = checkpoint.owner_max_issued_epoch[id];
      issued = std::max(issued, entry.shard_epoch);
    }
    auto status = window.MergeCheckpoint(checkpoint, false);
    if (!status.ok()) return status;
    routing.ApplyWindow(delta, window.removed);
    checkpoint.last_generation =
        std::max(checkpoint.last_generation, delta.generation);
  }
  for (uint64_t id = checkpoint.settled_prefix_window_id;
       id < checkpoint.last_generation;) {
    ++id;
    if (!records.contains(id) && !checkpoint.IsWindowCovered(id))
      checkpoint.MarkWindowSettled(id);
  }
  routing.generation = checkpoint.last_generation;
  routing.routing_commit_version = checkpoint.routing_commit_version;
  const auto dead = old_main.physical_node_id;
  const auto* old = routing.FindNode(dead);
  if (!old || old->boot_inc != old_main.boot_inc || old->node_index != 0)
    return Status::Corruption("invalid main route");
  const auto id = replacement.main_node_id;
  auto& next = routing.entries[old - routing.entries.data()];
  next.physical_node_id = id;
  next.boot_inc = replacement.main_boot_inc;
  next.rpc_endpoint = replacement.main_rpc_endpoint;
  for (auto& entry : routing.entries) {
    std::erase_if(entry.handoff_sources, [dead](const auto& source) {
      return source.source_node_id == dead;
    });
  }
  if (!routing.HasValidRanges())
    return Status::Corruption("invalid takeover handoff");
  pins.erase(dead);
  routing.membership_epoch = checkpoint.membership_epoch =
      replacement.membership_epoch + 1;
  checkpoint.entries = routing.entries;
  for (auto& entry : checkpoint.entries) entry.handoff_sources.clear();
  auto& inherited = checkpoint.inherited_sequence_floor[id];
  inherited = std::max(inherited, checkpoint.inherited_sequence_floor[dead]);
  auto& issued = checkpoint.owner_max_issued_epoch[id];
  issued = std::max(issued, checkpoint.owner_max_issued_epoch[dead]);
  return Status::OK();
}

Status DBImpl::RestoreTakeoverWindows(const PublishRecords& records,
                                      const RoutingCheckpoint& checkpoint) {
  const auto live = SnapshotActiveRangeMap();
  for (const auto& [id, record] : records) {
    if (checkpoint.IsWindowCovered(id)) continue;
    auto status = AcquireGlobalReshardProtection(id);
    if (!status.ok()) return status;
    MutexLock lock(&mutex_);
    ActiveRangeMap base, next;
    next.generation = id;
    for (const auto& entry : live->entries) {
      if (entry.writer_generation != id) continue;
      const auto participant = std::find_if(
          record.participants().begin(), record.participants().end(),
          [&](const auto& p) {
            return p.new_shard_epoch() == entry.shard_epoch &&
                   p.new_min_key() == entry.min_user_key_include &&
                   p.new_max_key() == entry.max_user_key_not_include;
          });
      if (participant == record.participants().end())
        return Status::Corruption("missing takeover participant");
      next.entries.push_back(entry);
      const auto& old = base.entries.emplace_back(ShardRouteEntry{
          entry.node_index, entry.physical_node_id, participant->old_min_key(),
          participant->old_max_key(), participant->old_shard_epoch(),
          entry.boot_inc});
      if (entry.node_index == 0 && !entry.handoff_sources.empty()) {
        history_shard_ =
            std::make_shared<ShardRoutingDelta>(old.RoutingDelta());
        history_cutoff_ = record.global_cutoff();
        covered_handoff_edit_id_.reset();
      }
    }
    if (next.entries.size() != static_cast<size_t>(record.participants_size()))
      return Status::Corruption("incomplete takeover window");
    flush_order_barriers_.try_emplace(
        id, ComputeFlushDependencies(base, next, std::nullopt));
  }
  return Status::OK();
}

Status DBImpl::SettleTakeoverWindows(const PublishRecords& records) {
  const auto main = LocalProcessIdentity().physical_node_id;
  std::map<uint64_t, const WindowPublishRecordPb*> ordered;
  const auto checkpoint = std::atomic_load(&persisted_checkpoint_);
  for (const auto& [id, record] : records) {
    if (!checkpoint->IsWindowCovered(id))
      ordered.emplace(record.routing_commit_version(), &record);
  }
  for (const auto& [version, record] : ordered) {
    ActiveReshardWindow window;
    auto& map = window.map;
    map.generation = record->window_id();
    map.routing_commit_version = version;
    const auto live = SnapshotActiveRangeMap();
    std::set<uint32_t> nodes;
    for (const auto& entry : live->entries) {
      if (entry.writer_generation != map.generation ||
          entry.physical_node_id == main)
        continue;
      nodes.insert(entry.physical_node_id);
      map.entries.push_back(entry);
    }

    WaitReArrangeSyncArg wait;
    auto status = RunWriterGenerationPhaseOnSurvivors(
        map,
        [&](const ActiveRangeMap::Entry& entry) {
          return XZ_GRPC_ASYNC_CALL(
              all_nodes[entry.node_index].grpc_client_to_db_node,
              WaitReArrangeSync, wait);
        },
        [](const auto&) { return Status::OK(); }, true);
    if (!status.ok()) return status;
    uint64_t target;
    {
      MutexLock lock(&mutex_);
      const auto barrier = flush_order_barriers_.find(map.generation);
      if (barrier == flush_order_barriers_.end() ||
          !barrier->second.waiting_sources_by_receiver.empty())
        return Status::Aborted("incomplete takeover flush coverage");
      window.ReleasePins(wal_retention_by_owner_);
      background_work_finished_signal_.SignalAll();
      target = last_completed_client_edit_id_;
    }
    status = CatchUpWindow(nodes, target, nullptr);
    if (!status.ok()) return status;
    status = RunWriterGenerationPhaseOnSurvivors(
        map,
        [&](const ActiveRangeMap::Entry& entry) {
          FinishAndRetireShardEpochArg request;
          request.set_generation(map.generation);
          request.set_shard_epoch(entry.shard_epoch);
          request.set_handoff_edit_id(target);
          AttachCoverage(request);
          // Takeover already persisted ownership before publishing ready.
          request.add_checkpoint_covered_windows(map.generation);
          return XZ_GRPC_ASYNC_CALL(
              all_nodes[entry.node_index].grpc_client_to_db_node,
              FinishAndRetireShardEpoch, request);
        },
        [](const auto&) { return Status::OK(); }, true);
    if (!status.ok()) return status;
    {
      std::unique_lock routing(change_range_mutex);
      auto settled =
          std::make_shared<ActiveRangeMap>(*SnapshotActiveRangeMap());
      for (const auto& entry : live->entries) {
        if (entry.writer_generation == map.generation)
          settled->FinishShard(entry.physical_node_id, entry.shard_epoch);
      }
      CommitActiveRangeMap(settled);
    }
    {
      MutexLock lock(&mutex_);
      flush_order_barriers_.erase(map.generation);
      if (writer_context_->generation == map.generation && history_shard_) {
        history_shard_.reset();
        history_cutoff_ = 0;
        covered_handoff_edit_id_ = target;
        InstallSuperVersionLocked(versions_->current());
      }
    }
    NotifyRoutingWaiters();
    window.retired = true;
    status = PersistWindow(window, false);
    if (!status.ok()) return status;
    ReleaseGlobalReshardProtection(map.generation);
  }
  return Status::OK();
}

Status DBImpl::PersistWindow(ActiveReshardWindow& window, bool cancelled) {
  // Serialize the read/merge/CAS, never hold the routing or allocation lock
  // over ZK.
  std::lock_guard lock(checkpoint_mu_);
  auto next = std::make_shared<RoutingCheckpointTracker>(
      *std::atomic_load(&persisted_checkpoint_));
  {
    std::lock_guard allocation(windows_.mu);
    windows_.CaptureIssued(*next);
  }
  next->membership_epoch = membership_epoch_.load();
  next->routing_commit_version =
      std::max(next->routing_commit_version,
               SnapshotActiveRangeMap()->routing_commit_version);
  auto status = window.MergeCheckpoint(*next, cancelled);
  if (!status.ok()) return status;
  return StoreCheckpoint(std::move(next));
}

DBImpl::PendingHandoffBarrier DBImpl::ComputeFlushDependencies(
    const ActiveRangeMap& base, const ActiveRangeMap& next,
    std::optional<uint32_t> removed) {
  PendingHandoffBarrier barrier;
  for (const auto& dst : next.entries) {
    if (dst.writer_generation != next.generation) continue;
    const auto receiver = dst.physical_node_id;
    barrier.pending_epochs.emplace(receiver, dst.shard_epoch);
    auto& waiting = barrier.waiting_sources_by_receiver[receiver];
    waiting.insert(receiver);
    for (const auto& src : base.entries) {
      if (src.physical_node_id == removed ||
          (!src.max_user_key_not_include.empty() &&
           src.max_user_key_not_include <= dst.min_user_key_include) ||
          (!dst.max_user_key_not_include.empty() &&
           dst.max_user_key_not_include <= src.min_user_key_include))
        continue;
      waiting.insert(src.physical_node_id);
    }
  }
  return barrier;
}

void DBImpl::RegisterFlushBarrierLocked(const ActiveRangeMap& base,
                                        const ActiveReshardWindow& window) {
  const auto& next = window.map;
  if (flush_order_barriers_.contains(next.generation)) return;
  flush_order_barriers_.emplace(
      next.generation, ComputeFlushDependencies(base, next, window.removed));
}

bool DBImpl::ShouldDeferFlushInstallLocked(uint32_t receiver,
                                           uint64_t generation) const {
  for (const auto& [id, barrier] : flush_order_barriers_) {
    if (generation < id) break;
    if (barrier.waiting_sources_by_receiver.contains(receiver)) return true;
  }
  return false;
}

void DBImpl::MarkHandoffSourceFlushedLocked(uint32_t source,
                                            uint64_t sealed_epoch) {
  for (auto& [id, barrier] : flush_order_barriers_) {
    const auto epoch = barrier.pending_epochs.find(source);
    if (epoch == barrier.pending_epochs.end() || epoch->second != sealed_epoch)
      continue;
    barrier.pending_epochs.erase(epoch);
    auto& waiting = barrier.waiting_sources_by_receiver;
    const auto before = waiting.size();
    for (auto& [receiver, sources] : waiting) sources.erase(source);
    std::erase_if(waiting,
                  [](const auto& entry) { return entry.second.empty(); });
    if (before != waiting.size()) {
      DrainDeferredLocalFlushesLocked();
      background_work_finished_signal_.SignalAll();
    }
    return;
  }
}

Status DBImpl::CancelWindow(ActiveReshardWindow& window) {
  if (window.committed || window.has_survivor_publish_record ||
      window.publish_uncertain)
    return Status::Aborted("cannot cancel irreversible window");
  const auto& participants = window.map;
  const auto generation = participants.generation;
  if (!spdk_env_ ||
      generation <= std::atomic_load(&persisted_checkpoint_)->last_generation) {
    const auto cancel = [&](const ActiveRangeMap::Entry& entry) {
      CancelWriterGenerationArg request;
      request.set_target_generation(generation);
      *request.mutable_target() = entry.RoutingDelta();
      return request;
    };
    auto status = RunWriterGenerationPhaseOnSurvivors(
        participants,
        [&](const ActiveRangeMap::Entry& entry) {
          return XZ_GRPC_ASYNC_CALL(
              all_nodes[entry.node_index].grpc_client_to_db_node,
              CancelWriterGeneration, cancel(entry));
        },
        [&](const auto& entry) {
          return CancelPreparedWriterGeneration(cancel(entry));
        },
        false);
    if (!status.ok()) return status;
  }
  auto status = PersistWindow(window, true);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    window.ReleasePins(wal_retention_by_owner_);
    flush_order_barriers_.erase(generation);
    DrainDeferredLocalFlushesLocked(generation);
    background_work_finished_signal_.SignalAll();
  }
  ReleaseWindow(window);
  return status;
}

Status DBImpl::FlushWindow(ActiveReshardWindow& window,
                           const std::atomic<bool>* paused) {
  const auto* map = &window.map;
  WaitReArrangeSyncArg wait;
  auto status = RunWriterGenerationPhaseOnSurvivors(
      *map,
      [&](const ActiveRangeMap::Entry& entry) {
        return XZ_GRPC_ASYNC_CALL(
            all_nodes[entry.node_index].grpc_client_to_db_node,
            WaitReArrangeSync, wait);
      },
      [&](const auto&) { return WaitUntilReshardingFlushSettled(paused); },
      true, paused);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    while (std::any_of(map->entries.begin(), map->entries.end(),
                       [&](const auto& entry) EXCLUSIVE_LOCKS_REQUIRED(mutex_) {
                         return entry.writer_generation == map->generation &&
                                IsComputeNodeExplicitlyLive(
                                    entry.physical_node_id) &&
                                HasOwnerWalRetentionLocked(
                                    entry.physical_node_id, entry.shard_epoch);
                       }) &&
           !(paused && paused->load()) && bg_error_.ok() && !shutting_down_ &&
           !storage_failover_frozen_) {
      background_work_finished_signal_.Wait();
    }
    if (!bg_error_.ok()) return bg_error_;
    if (shutting_down_ || storage_failover_frozen_) {
      return Status::Aborted("routing settlement interrupted");
    }
  }
  return Status::OK();
}

Status DBImpl::CatchUpWindow(const std::set<uint32_t>& nodes, uint64_t target,
                             const std::atomic<bool>* paused) {
  std::unique_lock lock(*static_cast<std::mutex*>(mutex_.GetMutex()));
  if (!commit_window_cv_.wait_for(lock, kXzGrpcDefaultTimeout, [&] {
        if ((paused && paused->load()) || has_bg_error_.load() ||
            shutting_down_ || storage_failover_frozen_)
          return true;
        for (size_t i = 0; i < client_follower_node_ids_.size(); ++i) {
          const auto node = client_follower_node_ids_[i];
          if (nodes.contains(node) && IsComputeNodeExplicitlyLive(node) &&
              (i >= follower_propagation_.size() ||
               follower_propagation_[i].progress.acked_watermark() < target))
            return false;
        }
        return true;
      }))
    return Status::UnavailableView("window catchup timed out");
  mutex_.AssertHeld();
  if (!bg_error_.ok()) return bg_error_;
  if (shutting_down_ || storage_failover_frozen_ ||
      (paused && paused->load())) {
    return Status::Aborted("window catchup interrupted");
  }
  return Status::OK();
}

void ActiveReshardWindow::CountCompletion(const Status& persisted,
                                          WriteFirstSharedLock& routing,
                                          uint64_t& completed) {
  if (!persisted.ok() || removed) return;
  std::unique_lock lock(routing);
  if (!completed_counted) {
    completed_counted = true;
    ++completed;
  }
}

Status DBImpl::FinishWindow(ActiveReshardWindow& window) {
  const auto* map = &window.map;
  const auto handoff_edit_id = window.target.value();
  const auto persist_and_release = [&] {
    auto status = PersistWindow(window, false);
    window.CountCompletion(status, change_range_mutex, reshard_completed_);
    if (!status.ok()) return status;
    thread_safe_print::ThreadSafePrintLine("rearrange_end:", map->generation,
                                           " target_edit=", handoff_edit_id);
    {
      const auto& slot =
          fg_block_slots_[map->generation % kReshardFgBlockSlots];
      if (slot.generation.load(std::memory_order_acquire) == map->generation) {
        thread_safe_print::ThreadSafePrintLine(
            "reshard_fg_stall window=" + std::to_string(map->generation) +
            " block_us=" +
            std::to_string(slot.block_us.load(std::memory_order_relaxed)) +
            " drain_us=" +
            std::to_string(slot.drain_us.load(std::memory_order_relaxed)) +
            " seal_us=" +
            std::to_string(slot.seal_us.load(std::memory_order_relaxed)) +
            " publish_us=" +
            std::to_string(slot.publish_us.load(std::memory_order_relaxed)) +
            " start_rt_ns=" +
            std::to_string(slot.start_rt_ns.load(std::memory_order_relaxed)) +
            " end_rt_ns=" +
            std::to_string(slot.end_rt_ns.load(std::memory_order_relaxed)));
      }
    }
    ReleaseWindow(window);
    return Status::OK();
  };
  if (window.retired) return persist_and_release();
  {
    MutexLock lock(&mutex_);
    const auto barrier = flush_order_barriers_.find(map->generation);
    if (barrier == flush_order_barriers_.end() ||
        !barrier->second.waiting_sources_by_receiver.empty()) {
      return Status::Aborted("window flush coverage incomplete");
    }
  }
  const auto finish = [&](const ActiveRangeMap::Entry& entry) {
    FinishAndRetireShardEpochArg request;
    request.set_generation(map->generation);
    request.set_shard_epoch(entry.shard_epoch);
    request.set_handoff_edit_id(handoff_edit_id);
    AttachCoverage(request);
    return request;
  };
  auto status = RunWriterGenerationPhaseOnSurvivors(
      *map,
      [&](const ActiveRangeMap::Entry& entry) {
        return XZ_GRPC_ASYNC_CALL(
            all_nodes[entry.node_index].grpc_client_to_db_node,
            FinishAndRetireShardEpoch, finish(entry));
      },
      [&](const auto& entry) {
        return FinishAndRetireShardEpoch(finish(entry));
      },
      true);
  if (!status.ok()) return status;
  {
    MutexLock lock(&mutex_);
    flush_order_barriers_.erase(map->generation);
  }
  {
    std::unique_lock routing(change_range_mutex);
    auto settled = std::make_shared<ActiveRangeMap>(*SnapshotActiveRangeMap());
    for (const auto& entry : map->entries) {
      if (entry.writer_generation == map->generation) {
        settled->FinishShard(entry.physical_node_id, entry.shard_epoch);
      }
    }
    CommitActiveRangeMap(settled);
    window.retired = true;
  }
  NotifyRoutingWaiters();
  return persist_and_release();
}

void ActiveReshardWindow::LogBlockingEvents(uint64_t publish_ack_rt_ns,
                                            const char* failed_stage) {
  if (seal_start_rt_ns) {
    thread_safe_print::ThreadSafePrintLine(
        "reshard_seal_start window=", map.generation,
        " event_rt_ns=", seal_start_rt_ns);
    if (seal_ack_rt_ns) {
      thread_safe_print::ThreadSafePrintLine(
          "reshard_seal_ack window=", map.generation,
          " cutoff=", map.previous_generation_ceiling,
          " event_rt_ns=", seal_ack_rt_ns);
    }
    if (failed_stage) {
      thread_safe_print::ThreadSafePrintLine(
          "reshard_interrupted window=", map.generation,
          " stage=", failed_stage);
    }
    seal_start_rt_ns = seal_ack_rt_ns = 0;
  }
  if (publish_ack_rt_ns) {
    thread_safe_print::ThreadSafePrintLine(
        "reshard_publish_ack window=", map.generation,
        " event_rt_ns=", publish_ack_rt_ns);
  }
}

Status DBImpl::PublishWindow(ActiveReshardWindow& publication) {
  const auto main = versions_->self_node_id_.load();
  const auto publish_request = [&](const ActiveRangeMap::Entry& entry) {
    PublishWriterGenerationArg request;
    *request.mutable_cutoff() = publication.seals[entry.node_index];
    request.set_global_cutoff(publication.map.previous_generation_ceiling);
    *request.mutable_window_record() = publication.record;
    AttachCoverage(request);
    return request;
  };
  {
    MutexLock lock(&mutex_);
    RegisterFlushBarrierLocked(*SnapshotActiveRangeMap(), publication);
  }
  const auto status = publication.PublishInOrder(
      main,
      [&] {
        return RunWriterGenerationPhaseOnSurvivors(
            publication.map,
            [&](const ActiveRangeMap::Entry& entry) {
              return XZ_GRPC_ASYNC_CALL(
                  all_nodes[entry.node_index].grpc_client_to_db_node,
                  PublishWriterGeneration, publish_request(entry));
            },
            [](const auto&) { return Status::OK(); }, true, nullptr,
            &publication);
      },
      [&] { return PersistWindow(publication, false); },
      [&](const auto& entry) {
        return PublishWriterGeneration(publish_request(entry));
      });
  if (!status.ok()) {
    if (!publication.committed) {
      auto cancelled = CancelWindow(publication);
      return cancelled.ok() ? status : cancelled;
    }
    return status;
  }
  const auto publish_ack_rt_ns = RealtimeClockNs();
  {
    MutexLock lock(&mutex_);
    owner_sequences_.Publish(publication.map);
  }
  {
    std::unique_lock routing(change_range_mutex);
    auto next = std::make_shared<ActiveRangeMap>(*SnapshotActiveRangeMap());
    next->ApplyWindow(publication.map, publication.removed);
    next->routing_commit_version = publication.map.routing_commit_version;
    for (const auto& entry : publication.map.entries) {
      if (entry.writer_generation == publication.map.generation &&
          IsComputeNodeExplicitlyLive(entry.physical_node_id)) {
        all_nodes[entry.node_index].UpdateRangeBounds(entry);
      }
    }
    CommitActiveRangeMap(next);
  }
  publication.published = true;
  {
    const uint64_t gen = publication.map.generation;
    auto& slot = fg_block_slots_[gen % kReshardFgBlockSlots];
    if (slot.generation.load(std::memory_order_acquire) == gen) {
      const uint64_t now_mono = SteadyClockNs();
      const uint64_t start_mono =
          slot.start_mono_ns.load(std::memory_order_relaxed);
      const uint64_t seal_done =
          slot.seal_done_mono_ns.load(std::memory_order_relaxed);
      slot.end_rt_ns.store(RealtimeClockNs(), std::memory_order_relaxed);
      if (now_mono >= start_mono) {
        slot.block_us.store((now_mono - start_mono) / 1000,
                            std::memory_order_relaxed);
      }
      if (seal_done != 0 && now_mono >= seal_done) {
        slot.publish_us.store((now_mono - seal_done) / 1000,
                              std::memory_order_relaxed);
      }
    }
  }
  NotifyRoutingWaiters();
  publication.LogBlockingEvents(publish_ack_rt_ns, nullptr);
  return Status::OK();
}

Status DBImpl::AcquireGlobalReshardProtection(uint64_t token) {
  std::vector<CompactionAttempt> drain;
  auto status = authority_->BeginProtection(token, &drain);
  if (!status.ok() || drain.empty()) return status;
  status = DrainCompactionAttempts(drain);
  authority_->CompleteProtectionDrain(status);
  return status;
}

void DBImpl::ReleaseGlobalReshardProtection(uint64_t token) {
  authority_->EndProtection(token);
}

Status DBImpl::DrainCompactionAttempts(
    const std::vector<CompactionAttempt>& in_flight) {
  const auto deadline =
      std::chrono::steady_clock::now() + kXzGrpcDefaultTimeout;
  MutexLock lock(&mutex_);
  ++protection_drain_waiters_;
  auto done = gsl::finally([&] { --protection_drain_waiters_; });
  for (;;) {
    if (!bg_error_.ok()) return bg_error_;
    if (shutting_down_ || storage_failover_frozen_) {
      return Status::Aborted("compaction fence preparation interrupted");
    }
    const bool draining = std::any_of(
        in_flight.begin(), in_flight.end(), [&](const auto& attempt) {
          ReserveRequest reservation;
          if (!reservation_table_->GetJob(attempt.first, &reservation,
                                          nullptr) ||
              reservation.attempt != attempt.second)
            return false;
          std::lock_guard failure_lock(executor_outputs_mu_);
          if (reservation.owner_node_id ==
              LocalProcessIdentity().physical_node_id)
            return true;
          const auto failure =
              confirmed_compute_failures_.find(reservation.owner_node_id);
          return failure == confirmed_compute_failures_.end() ||
                 !failure->second.replica_mem_repaired;
        });
    if (!draining) return Status::OK();
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline)
      return Status::Aborted("compaction fence drain timed out");
    background_work_finished_signal_.WaitUntil(
        std::min(deadline, now + std::chrono::milliseconds(50)));
  }
}

Status ReshardWindows::Register(const ActiveRangeMap& current,
                                const ActiveRangeMap& base, ActiveRangeMap next,
                                size_t first, size_t last, Window* result) {
  if (first >= last || last > next.entries.size() || !next.HasValidRanges()) {
    return Status::InvalidArgument("invalid window");
  }
  auto state = std::make_shared<ActiveReshardWindow>();
  if (next.entries.size() != base.entries.size()) {
    for (const auto& e : base.entries) {
      if (!next.FindNode(e.physical_node_id))
        state->removed = e.physical_node_id;
    }
    if (!state->removed || !frozen.contains(*state->removed) ||
        !current.FindNode(*state->removed))
      return Status::Aborted("stale takeover");
  }
  auto participants = std::span(next.entries).subspan(first, last - first);
  for (const auto& e : participants) {
    const auto id = e.physical_node_id;
    const auto* old = base.FindNode(id);
    const auto* now = current.FindNode(id);
    if (!now || !old || !e.boot_inc || now->boot_inc != e.boot_inc ||
        old->boot_inc != e.boot_inc || now->node_index != e.node_index ||
        now->writer_generation != old->writer_generation ||
        now->shard_epoch != old->shard_epoch ||
        now->min_user_key_include != old->min_user_key_include ||
        now->max_user_key_not_include != old->max_user_key_not_include ||
        occupied.contains(id) || (!state->removed && frozen.contains(id))) {
      return Status::Aborted("window participants changed or busy");
    }
  }
  for (const auto& e : participants) {
    if (std::max(e.shard_epoch, last_epoch[e.physical_node_id]) == UINT64_MAX)
      return Status::IOError("shard epoch exhausted");
  }
  last_generation = std::max(last_generation, current.generation);
  if (last_generation == UINT64_MAX)
    return Status::IOError("writer generation exhausted");
  next.generation = ++last_generation;
  for (auto& e : participants) {
    if (!AllocateShardEpoch(e.shard_epoch, &last_epoch[e.physical_node_id],
                            &e.shard_epoch)) {
      return Status::IOError("shard epoch exhausted");
    }
    e.writer_generation = next.generation;
  }
  for (const auto& e : participants)
    occupied.emplace(e.physical_node_id, next.generation);
  state->map = std::move(next);
  active.emplace(state->map.generation, state);
  *result = std::move(state);
  return Status::OK();
}

void ReshardWindows::Release(const ActiveReshardWindow& window) {
  const auto id = window.map.generation;
  std::erase_if(occupied, [id](const auto& item) { return item.second == id; });
  active.erase(id);
}

std::vector<ReshardWindows::Window> ReshardWindows::Freeze(uint32_t dead,
                                                           uint32_t taker) {
  frozen.insert(dead);
  frozen.insert(taker);
  std::vector<Window> related;
  for (const auto node : {dead, taker}) {
    auto it = occupied.find(node);
    if (it == occupied.end()) continue;
    auto window = active.at(it->second);
    if (!related.empty() && related.front() == window) continue;
    window->paused = true;
    related.push_back(window);
  }
  return related;
}

void DBImpl::ReleaseWindow(ActiveReshardWindow& window) {
  std::lock_guard lock(windows_.mu);
  windows_.Release(window);
  ReleaseGlobalReshardProtection(window.map.generation);
}

ReshardWindowResult ActiveReshardWindow::Result(Status status,
                                                bool retry) const {
  using Outcome = ReshardWindowOutcome;
  const bool irreversible = committed || has_survivor_publish_record ||
                            publish_uncertain || published || retired;
  if (!status.ok()) {
    return {irreversible ? Outcome::kFailedCommittedPending
                         : Outcome::kFailedRecoverable,
            map.generation, std::move(status)};
  }
  if (retry) {
    return {Outcome::kNeedReplan, map.generation,
            Status::Aborted("previous window settled, refresh plan")};
  }
  if (published && retired && (removed || completed_counted)) {
    return {Outcome::kCompleted, map.generation, Status::OK()};
  }
  if (irreversible) {
    return {Outcome::kFailedCommittedPending, map.generation,
            Status::Aborted("reshard window incomplete")};
  }
  return {Outcome::kCancelled, map.generation, Status::OK()};
}

std::optional<ReshardWindowResult> ReshardWindows::WaitForSpace(
    const ActiveReshardWindow& window, unsigned retries,
    std::chrono::steady_clock::time_point deadline,
    const std::atomic<bool>& closing, uint64_t base_epoch,
    const std::atomic<uint64_t>& membership_epoch,
    const std::atomic<bool>* abort_flag) {
  using Clock = std::chrono::steady_clock;
  using Outcome = ReshardWindowOutcome;
  std::unique_lock lock(mu);
  const auto interrupted = [&] {
    if (closing || window.paused || base_epoch != membership_epoch.load() ||
        (abort_flag && abort_flag->load(std::memory_order_acquire)))
      return true;
    return !window.removed &&
           std::ranges::any_of(window.map.entries, [&](const auto& e) {
             return e.writer_generation == window.map.generation &&
                    frozen.contains(e.physical_node_id);
           });
  };
  const auto wake =
      std::min(deadline, Clock::now() + std::chrono::milliseconds(250));
  if (interrupted() ||
      (retries < 20 && changed.wait_until(lock, wake, interrupted))) {
    return ReshardWindowResult{Outcome::kCancelled, window.map.generation,
                               Status::Aborted("reshard retry interrupted")};
  }
  if (retries >= 20 || Clock::now() >= deadline) {
    return window.Result(Status::NoSpace("reshard retry limit reached"));
  }
  return std::nullopt;
}

Status DBImpl::WaitForWalRetentionPins(const ActiveReshardWindow& window,
                                       PendingEditControlCompletion& completion,
                                       Status issued) {
  if (!issued.ok()) completion.cancelled.store(true, std::memory_order_release);
  auto pinned = completion.Wait();
  if (!pinned.ok()) return issued.ok() ? pinned : issued;

  MutexLock lock(&mutex_);
  if (!issued.ok()) {
    window.ReleasePins(wal_retention_by_owner_);
    background_work_finished_signal_.SignalAll();
    return issued;
  }
  if (!bg_error_.ok()) return bg_error_;
  if (shutting_down_ || storage_failover_frozen_) {
    return Status::Aborted("writer preparation interrupted");
  }
  for (const auto& entry : window.map.entries) {
    if (entry.writer_generation != window.map.generation) continue;
    const auto pin = wal_retention_by_owner_.find(entry.physical_node_id);
    if (pin == wal_retention_by_owner_.end() ||
        pin->second != WalRetentionPin{entry.shard_epoch,
                                       storage_failover_epoch_.load(),
                                       storage_freeze_transition_id_.load()} ||
        !IsRoutingInstanceLive(entry.physical_node_id, entry.boot_inc)) {
      return Status::Aborted("window participant or WAL retention pin changed");
    }
  }
  return Status::OK();
}

ReshardWindowResult DBImpl::ExecuteReshardWindow(
    const ActiveRangeMap& base, ActiveRangeMap plan, uint64_t minimum_cutoff,
    size_t first, size_t last, const std::atomic<bool>* abort_flag) {
  using Outcome = ReshardWindowOutcome;
  using Clock = std::chrono::steady_clock;
  unsigned retries = 0;
  Clock::time_point deadline;
  const auto aborted = [&] {
    return abort_flag && abort_flag->load(std::memory_order_acquire);
  };
  const auto cancel_running = [&] {
    if (resharding_closing_) return true;
    if (!aborted()) return false;
    std::lock_guard lock(sample_mu_);
    return planner_stop_ || !reshard_planner_.dag_invalidated;
  };
  const auto main_id = versions_->self_node_id_.load();
  for (;;) {
    ReshardWindows::Window state;
    bool retry = false;
    {
      std::lock_guard lock(windows_.mu);
      if (resharding_closing_)
        return {Outcome::kCancelled, 0, Status::IOError("DB is closing")};
      if (aborted())
        return {Outcome::kCancelled, 0, Status::Aborted("reshard cancelled")};
      if (first >= last || last > plan.entries.size()) {
        return {Outcome::kFailedRecoverable, 0,
                Status::InvalidArgument("window")};
      }
      std::lock_guard live(membership_live_mu_);
      for (size_t i = first; i < last; ++i) {
        const auto& e = plan.entries[i];
        const auto boot = follower_boot_incarnations_.find(e.physical_node_id);
        if (e.physical_node_id == main_id
                ? e.boot_inc != ProcessBootInc()
                : (!explicit_live_followers_.contains(e.physical_node_id) ||
                   boot == follower_boot_incarnations_.end() ||
                   boot->second != e.boot_inc)) {
          return {Outcome::kFailedRecoverable, 0,
                  Status::Aborted("window participant incarnation changed")};
        }
      }
      const auto busy =
          windows_.occupied.find(plan.entries[first].physical_node_id);
      if (busy != windows_.occupied.end()) {
        state = windows_.active.at(busy->second);
        if (state->running || state->paused ||
            windows_.frozen.contains(busy->first)) {
          return {Outcome::kFailedRecoverable, 0,
                  Status::Aborted("window participant busy")};
        }
        state->running = true;
        retry = true;
      } else {
        auto current = SnapshotActiveRangeMap();
        const bool resharding = plan.entries.size() == base.entries.size();
        if (resharding &&
            (base.membership_epoch != membership_epoch_.load() ||
             !reshard::ValidatePlan(*current, base, plan, first, last))) {
          return {Outcome::kFailedRecoverable, 0,
                  Status::Aborted("stale or invalid reshard plan")};
        }
        auto status =
            windows_.Register(*current, base, plan, first, last, &state);
        if (!status.ok()) return {Outcome::kFailedRecoverable, 0, status};
        if (resharding) {
          std::string nodes;
          for (size_t i = first; i < last; ++i) {
            const auto& e = base.entries[i];
            if (!nodes.empty()) nodes += ",";
            nodes += std::to_string(e.physical_node_id);
          }
          thread_safe_print::ThreadSafePrintLine(
              "reshard_plan window=" + std::to_string(state->map.generation) +
              " nodes=" + nodes);
        }
      }
      ++windows_.workers;
    }
    auto done = gsl::finally([&] {
      std::lock_guard lock(windows_.mu);
      --windows_.workers;
      state->running = false;
      windows_.changed.notify_all();
    });
    if (retry) {
      const auto status =
          state->committed ? ResumeWindow(state) : CancelWindow(*state);
      return state->Result(status, retry);
    }
    auto& next = state->map;
    const auto participants =
        std::span(next.entries).subspan(first, last - first);
    auto status = AcquireGlobalReshardProtection(next.generation);
    if (!status.ok()) {
      auto persisted = PersistWindow(*state, true);
      if (!persisted.ok()) return state->Result(persisted);
      ReleaseWindow(*state);
      return state->Result(status);
    }
    std::shared_ptr<PendingEditControlCompletion> pin_completion;
    status = EnqueueWalRetentionPins(next, &pin_completion);
    if (status.ok() && spdk_env_) {
      std::lock_guard lock(checkpoint_mu_);
      auto issued = std::make_shared<RoutingCheckpointTracker>(
          *std::atomic_load(&persisted_checkpoint_));
      {
        std::lock_guard allocation(windows_.mu);
        windows_.CaptureIssued(*issued);
      }
      status = StoreCheckpoint(std::move(issued));
    }
    if (pin_completion)
      status = WaitForWalRetentionPins(*state, *pin_completion, status);
    if (status.ok()) {
      if (state->paused) {
        return {Outcome::kCancelled, next.generation,
                Status::Aborted("window frozen before prepare")};
      }
      if (cancel_running()) return state->Result(CancelWindow(*state));
      const auto prepare = [&](const ActiveRangeMap::Entry& entry) {
        PrepareWriterGenerationArg request;
        request.set_target_generation(next.generation);
        request.set_old_shard_epoch(
            base.FindNode(entry.physical_node_id)->shard_epoch);
        *request.mutable_target() = entry.RoutingDelta();
        return request;
      };
      status = RunWriterGenerationPhaseOnSurvivors(
          next,
          [&](const ActiveRangeMap::Entry& entry) {
            return XZ_GRPC_ASYNC_CALL(
                all_nodes[entry.node_index].grpc_client_to_db_node,
                PrepareWriterGeneration, prepare(entry));
          },
          [&](const auto& entry) {
            return PrepareWriterGeneration(prepare(entry));
          },
          false);
    }
    if (state->paused) {
      return {Outcome::kCancelled, next.generation,
              Status::Aborted("window frozen before seal")};
    }
    if (cancel_running()) return state->Result(CancelWindow(*state));
    if (!status.ok()) {
      auto cancelled = CancelWindow(*state);
      if (!cancelled.ok()) return state->Result(cancelled);
      if (!status.IsNoSpace()) return state->Result(status);
      if (!retries) deadline = Clock::now() + std::chrono::seconds(5);
      auto result = windows_.WaitForSpace(
          *state, retries++, deadline, resharding_closing_,
          base.membership_epoch, membership_epoch_, abort_flag);
      if (result) return *result;
      continue;
    }

    thread_safe_print::ThreadSafePrintLine("rearrange_start:", next.generation);
    {
      auto& slot = fg_block_slots_[next.generation % kReshardFgBlockSlots];
      slot.generation.store(0, std::memory_order_relaxed);
      slot.block_us.store(0, std::memory_order_relaxed);
      slot.drain_us.store(0, std::memory_order_relaxed);
      slot.seal_us.store(0, std::memory_order_relaxed);
      slot.publish_us.store(0, std::memory_order_relaxed);
      slot.seal_done_mono_ns.store(0, std::memory_order_relaxed);
      slot.end_rt_ns.store(0, std::memory_order_relaxed);
      const uint64_t t0_mono = SteadyClockNs();
      slot.start_mono_ns.store(t0_mono, std::memory_order_relaxed);
      slot.drain_done_mono_ns.store(t0_mono, std::memory_order_relaxed);
      slot.start_rt_ns.store(RealtimeClockNs(), std::memory_order_relaxed);
      slot.generation.store(next.generation, std::memory_order_release);
    }
    state->seals.resize(all_nodes.size());
    {
      std::unique_lock routing(change_range_mutex);
      for (const auto& entry : participants) {
        auto& cutoff = state->seals[entry.node_index];
        const auto& old = *base.FindNode(entry.physical_node_id);
        cutoff.set_old_generation(old.writer_generation);
        cutoff.set_target_generation(next.generation);
        cutoff.set_old_shard_epoch(old.shard_epoch);
        *cutoff.mutable_target() = entry.RoutingDelta();
      }
    }
    {
      auto& slot = fg_block_slots_[next.generation % kReshardFgBlockSlots];
      if (slot.generation.load(std::memory_order_acquire) == next.generation) {
        const uint64_t t1_mono = SteadyClockNs();
        const uint64_t t0_mono =
            slot.start_mono_ns.load(std::memory_order_relaxed);
        slot.drain_done_mono_ns.store(t1_mono, std::memory_order_relaxed);
        if (t1_mono >= t0_mono) {
          slot.drain_us.store((t1_mono - t0_mono) / 1000,
                              std::memory_order_relaxed);
        }
      }
    }

    if (state->paused) {
      return {Outcome::kCancelled, next.generation,
              Status::Aborted("window frozen before cutoff")};
    }
    if (cancel_running()) return state->Result(CancelWindow(*state));
    state->seal_start_rt_ns = RealtimeClockNs();
    const char* stage = "seal";
    auto log_events = gsl::finally([&] { state->LogBlockingEvents(0, stage); });
    uint64_t boundary = minimum_cutoff;
    status = state->SealParticipants(
        participants, main_id,
        [&](uint32_t node) -> std::optional<uint64_t> {
          std::lock_guard lock(membership_live_mu_);
          if (!explicit_live_followers_.contains(node)) return std::nullopt;
          const auto boot = follower_boot_incarnations_.find(node);
          return boot == follower_boot_incarnations_.end() ? 0 : boot->second;
        },
        [&](const ActiveRangeMap::Entry& entry,
            const SealShardEpochArg& cutoff) {
          return XZ_GRPC_ASYNC_CALL(
              all_nodes[entry.node_index].grpc_client_to_db_node,
              SealShardEpoch, cutoff);
        },
        [&](const auto& cutoff, uint64_t* highest) {
          return SealShardEpoch(cutoff, highest);
        },
        &boundary);
    if (!status.ok()) {
      const auto cancelled = CancelWindow(*state);
      return state->Result(cancelled.ok() ? status : cancelled);
    }
    state->seal_ack_rt_ns = RealtimeClockNs();
    stage = "cutoff";
    {
      auto& slot = fg_block_slots_[next.generation % kReshardFgBlockSlots];
      if (slot.generation.load(std::memory_order_acquire) == next.generation) {
        const uint64_t t2_mono = SteadyClockNs();
        const uint64_t t1_mono =
            slot.drain_done_mono_ns.load(std::memory_order_relaxed);
        slot.seal_done_mono_ns.store(t2_mono, std::memory_order_relaxed);
        if (t2_mono >= t1_mono) {
          slot.seal_us.store((t2_mono - t1_mono) / 1000,
                             std::memory_order_relaxed);
        }
      }
    }
    next.previous_generation_ceiling = boundary;
    next.BuildHandoffSources(base.entries, first, last, state->removed);
    next.membership_epoch = membership_epoch_.load();
    {
      std::lock_guard lock(windows_.mu);
      windows_.last_decision_version =
          std::max(windows_.last_decision_version,
                   SnapshotActiveRangeMap()->routing_commit_version);
      next.routing_commit_version = ++windows_.last_decision_version;
    }
    {
      MutexLock lock(&mutex_);
      status = state->BuildRecord(base, wal_retention_by_owner_);
    }
    if (!status.ok()) {
      auto cancelled = CancelWindow(*state);
      return state->Result(cancelled.ok() ? status : cancelled);
    }
    {
      std::lock_guard lock(windows_.mu);
      if (state->paused) {
        return {Outcome::kCancelled, next.generation,
                Status::Aborted("window frozen at cutoff")};
      }
    }
    if (cancel_running()) return state->Result(CancelWindow(*state));
    stage = "publish";
    return state->Result(ResumeWindow(state));
  }
}

Status DBImpl::ResumeWindow(const ReshardWindows::Window& window) {
  if (!window->published) {
    const auto status = PublishWindow(*window);
    if (!status.ok()) return status;
  }
  if (window->paused) return Status::Aborted("window frozen after publish");
  return SettleWindows({window}, std::nullopt);
}

Status DBImpl::SettleWindows(const std::vector<ReshardWindows::Window>& group,
                             std::optional<uint32_t> dead) {
  std::set<uint32_t> nodes;
  if (dead) {
    std::lock_guard lock(windows_.mu);
    nodes = windows_.frozen;
  }
  const auto* paused = dead ? nullptr : &group.front()->paused;
  return ReshardWindows::Settle(
      group, std::move(nodes), dead,
      [&](auto& window) { return FlushWindow(window, paused); },
      [&] {
        MutexLock lock(&mutex_);
        return last_completed_client_edit_id_;
      },
      [&](const auto& participants, uint64_t target) {
        return CatchUpWindow(participants, target, paused);
      },
      [&](auto& window) {
        {
          std::lock_guard lock(windows_.mu);
          if (!dead && window.paused)
            return Status::Aborted("window frozen before finish");
        }
        return FinishWindow(window);
      });
}

void DBImpl::ReportClientSamples(const ReportClientSamplesArg& request) {
  const auto k = my_config::g_xz_config.GetReshardWindowNodeCnt();
  std::lock_guard lock(sample_mu_);
  if (planner_stop_ || dag_active_.load(std::memory_order_acquire) || k < 2)
    return;
  if (reshard_planner_.Report(routing_cache_, request))
    round_ready_.notify_one();
}

bool ReshardPlannerState::Report(const RoutingCache& cache,
                                 const ReportClientSamplesArg& request) {
  if (settling_takeover.load(std::memory_order_acquire) ||
      (dag_invalidated && !reset_streak_requested))
    return false;
  auto map = cache.Load();
  if (!map || map->entries.size() < 2) return false;
  const auto before = rounds.size();
  for (const auto& s : request.samples()) {
    if (s.op_type() > 1) continue;
    reshard::Pools pools;
    if (samples.Add(*map,
                    {s.key(), s.op_type() == 1, s.delay_ns(), s.node_id(),
                     s.shard_epoch()},
                    pools)) {
      rounds.push_back({map, std::move(pools)});
    }
  }
  return rounds.size() != before;
}

static std::string DagTimestamp() {
  using namespace std::chrono;
  return " ts_ms=" + std::to_string(duration_cast<milliseconds>(
                                        system_clock::now().time_since_epoch())
                                        .count());
}

void DBImpl::DispatchReshardTask(uint64_t dag_id, const reshard::DagPlan& dag,
                                 size_t task_id) {
  struct Dispatch {
    DBImpl* db;
    uint64_t dag_id;
    reshard::WindowTask task;
    reshard::DagPlan snapshot;
  };
  reshard_workers_->PostWork(
      [](void* arg) {
        std::unique_ptr<Dispatch> job(static_cast<Dispatch*>(arg));
        auto* db = job->db;
        const auto& task = job->task;
        const auto log_task = [&](uint64_t window, const char* phase,
                                  const char* status) {
          thread_safe_print::ThreadSafePrintLine(
              "reshard_dag_task dag=" + std::to_string(job->dag_id) + " task=" +
              std::to_string(task.id) + " window=" + std::to_string(window) +
              " first=" + std::to_string(task.first) +
              " last=" + std::to_string(task.last) + " phase=" + phase +
              " status=" + status + DagTimestamp());
        };
        log_task(0, "start", "running");
        const auto base = db->SnapshotActiveRangeMap();
        using Outcome = ReshardWindowOutcome;
        ReshardWindowResult result{Outcome::kNeedReplan, 0, Status::OK()};
        if (db->reshard_planner_.dag_abort_flag.load(
                std::memory_order_acquire)) {
          result.outcome = Outcome::kCancelled;
        } else if (base && job->snapshot.Matches(*base, task)) {
          auto next = *base;
          reshard::DagPlan::ApplyTask(task, next.entries);
          result = db->ExecuteReshardWindow(
              *base, std::move(next), 0, task.first, task.last,
              &db->reshard_planner_.dag_abort_flag);
          if (!result.status.ok())
            thread_safe_print::ThreadSafePrintLineToStdErr(
                "resharding failed:", result.status.ToString());
        }
        log_task(result.window_id, "end",
                 result.outcome == Outcome::kCompleted   ? "ok"
                 : result.outcome == Outcome::kCancelled ? "cancelled"
                                                         : "aborted");
        {
          std::lock_guard lock(db->sample_mu_);
          db->completed_tasks_.push_back(
              {job->dag_id, task.id, result.outcome});
        }
        db->round_ready_.notify_one();
      },
      new Dispatch{this,
                   dag_id,
                   dag.tasks[task_id],
                   {dag.membership_epoch, dag.expected, {}}});
}

void DBImpl::PlanRounds() {
  const auto& cfg = my_config::g_xz_config;
  auto& state = reshard_planner_;
  reshard::Planner planner;
  uint64_t round_id = 0;
  for (;;) {
    std::unique_lock lock(sample_mu_);
    round_ready_.wait(lock, [&] {
      return planner_stop_ || state.reset_streak_requested ||
             (!state.dag_invalidated &&
              !state.settling_takeover.load(std::memory_order_acquire) &&
              !state.rounds.empty());
    });
    if (planner_stop_) return;
    if (state.reset_streak_requested) {
      planner.ResetStreak();
      state.reset_streak_requested = false;
      state.dag_invalidated = false;
      continue;
    }
    planning_active_.store(true, std::memory_order_release);
    auto round = std::move(state.rounds.front());
    state.rounds.pop_front();
    lock.unlock();

    std::string load_summary;
    for (size_t i = 0; i < round.map->entries.size() && i < round.pools.size();
         ++i) {
      const auto& pool = round.pools[i];
      uint64_t sum_ns = 0;
      for (const auto& s : pool) sum_ns += s.delay;
      const uint64_t avg_us = pool.empty() ? 0 : (sum_ns / pool.size()) / 1000;
      if (!load_summary.empty()) load_summary += " ";
      load_summary += "node" +
                      std::to_string(round.map->entries[i].physical_node_id) +
                      "=n:" + std::to_string(pool.size()) +
                      "/avg:" + std::to_string(avg_us) + "us";
    }
    const auto k = cfg.GetReshardWindowNodeCnt();
    auto dag = planner.Build(*round.map, std::move(round.pools), k,
                             cfg.GetReshardImbalanceRatio(), ++round_id);
    lock.lock();
    if (dag.tasks.empty() || planner_stop_ || state.dag_invalidated ||
        state.reset_streak_requested) {
      planning_active_.store(false, std::memory_order_release);
      lock.unlock();
      continue;
    }
    state.dag_abort_flag.store(false, std::memory_order_release);
    dag_active_.store(true, std::memory_order_release);
    lock.unlock();

    constexpr uint64_t kDagToken = 0;
    const auto protection = AcquireGlobalReshardProtection(kDagToken);
    if (!protection.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "reshard protection failed: ", protection.ToString());
      state.dag_abort_flag.store(true, std::memory_order_release);
    }
    thread_safe_print::ThreadSafePrintLine(
        "reshard_plan_load dag=" + std::to_string(round_id) + " " +
        load_summary);
    thread_safe_print::ThreadSafePrintLine(
        "reshard_dag_start dag=" + std::to_string(round_id) +
        " tasks=" + std::to_string(dag.tasks.size()) +
        " k=" + std::to_string(k) + DagTimestamp());
    reshard::DagScheduler scheduler(dag);
    std::set<uint32_t> preheated_nodes;
    std::vector<std::unique_ptr<
        AsyncClientCallBaseWithType<PrepareWriterGenerationReply>>>
        calls;
    const auto send_preheat = [&](const reshard::DagPlan::Node& node,
                                  bool release) {
      const auto id = node.physical_node_id;
      if (static_cast<size_t>(node.node_index) >= all_nodes.size() ||
          all_nodes[node.node_index].physical_node_id != id ||
          !IsRoutingInstanceLive(id, node.boot_inc))
        return;
      PrepareWriterGenerationArg request;
      request.set_old_shard_epoch(release ? 1 : 0);
      if (id == versions_->self_node_id_.load()) {
        PrepareWriterGeneration(request);
      } else {
        auto* client = all_nodes[node.node_index].grpc_client_to_db_node;
        if (!client) return;
        calls.push_back(
            XZ_GRPC_ASYNC_CALL(client, PrepareWriterGeneration, request));
      }
      if (!release) preheated_nodes.insert(id);
    };
    const auto preheat_upcoming_dag_nodes = [&] {
      for (size_t index : scheduler.PendingIdleSlots()) {
        const auto& node = dag.expected[index];
        if (preheated_nodes.contains(node.physical_node_id)) continue;
        {
          std::lock_guard guard(windows_.mu);
          if (windows_.occupied.contains(node.physical_node_id)) continue;
        }
        send_preheat(node, false);
      }
    };
    const auto drain_preheat = [&] {
      for (auto& call : calls) {
        call->Wait();
        const auto& rpc = *call->GetStatus();
        if (!rpc.ok()) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "DAG WAL preheat RPC failed: ", rpc.error_message());
        }
      }
      calls.clear();
    };
    size_t done = 0;
    std::deque<CompletedTask> finished;
    while (scheduler.Active()) {
      state.AbortPendingIfRequested(scheduler);
      for (size_t id : scheduler.NextReady()) {
        if (state.dag_abort_flag.load(std::memory_order_acquire))
          scheduler.OnFinished(id, false);
        else
          DispatchReshardTask(round_id, dag, id);
      }
      if (!scheduler.HasRunning()) break;
      if (!state.dag_abort_flag.load(std::memory_order_acquire))
        preheat_upcoming_dag_nodes();

      lock.lock();
      round_ready_.wait(lock, [&] {
        return !completed_tasks_.empty() ||
               ((planner_stop_ || state.dag_invalidated) &&
                !scheduler.Aborted());
      });
      finished.swap(completed_tasks_);
      lock.unlock();

      state.AbortPendingIfRequested(scheduler);
      for (const auto& event : finished) {
        if (event.dag_id != round_id) continue;
        const bool completed =
            event.outcome == ReshardWindowOutcome::kCompleted;
        if (completed)
          ++done;
        else
          state.dag_abort_flag.store(true, std::memory_order_release);
        scheduler.OnFinished(event.task_id, completed);
        if (completed && !scheduler.Aborted()) dag.OnCompleted(event.task_id);
      }
      finished.clear();
    }

    drain_preheat();
    for (const auto& node : dag.expected) {
      if (preheated_nodes.contains(node.physical_node_id))
        send_preheat(node, true);
    }
    drain_preheat();
    if (protection.ok()) ReleaseGlobalReshardProtection(kDagToken);
    thread_safe_print::ThreadSafePrintLine(
        "reshard_dag_end dag=" + std::to_string(round_id) + " done=" +
        std::to_string(done) + "/" + std::to_string(dag.tasks.size()) +
        " status=" + (scheduler.Aborted() ? "aborted" : "ok") + DagTimestamp());
    lock.lock();
    state.Clear();
    planner.ResetStreak();
    dag_active_.store(false, std::memory_order_release);
    planning_active_.store(false, std::memory_order_release);
    lock.unlock();
  }
}

Status ActiveRangeMap::RestoreCheckpoint(const RoutingCheckpoint& checkpoint) {
  if (checkpoint.entries.size() != entries.size() ||
      checkpoint.membership_epoch > membership_epoch)
    return Status::Corruption(
        "checkpoint membership differs from startup peers");
  ActiveRangeMap restored;
  restored.routing_commit_version = checkpoint.routing_commit_version;
  restored.membership_epoch = membership_epoch;
  restored.generation = checkpoint.last_generation;
  for (const auto& saved : checkpoint.entries) {
    const auto* peer = FindNode(saved.physical_node_id);
    if (!peer || peer->node_index != saved.node_index)
      return Status::Corruption("checkpoint owner differs from startup peer");
    auto& entry = restored.entries.emplace_back(*peer);
    entry.shard_epoch = saved.shard_epoch;
    entry.min_user_key_include = saved.min_user_key_include;
    entry.max_user_key_not_include = saved.max_user_key_not_include;
  }
  if (!restored.HasValidRanges())
    return Status::Corruption("invalid startup routing checkpoint");
  *this = std::move(restored);
  return Status::OK();
}

void DBImpl::PrepareConnectToOtherNodes() {
  all_nodes.reserve(options_.client_cnt + 1);

  const int range_cnt = options_.client_cnt + 1;

  auto keys = my_config::g_xz_config.GetKeySpaceExample();
  std::ranges::sort(keys);
  size_t each_range = keys.size() / range_cnt;
  bool duplicate_boundary = false;
  for (int i = 2; i < range_cnt; ++i) {
    duplicate_boundary |=
        keys[each_range * (i - 1) - 1] == keys[each_range * i - 1];
  }
  if (duplicate_boundary) {
    keys.erase(std::unique(keys.begin(), keys.end()), keys.end());
    each_range = keys.size() / range_cnt;
  }
  if (each_range == 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "key space sample has too few distinct routing boundaries");
    std::abort();
  }

  all_nodes.emplace_back();
  auto map = std::make_shared<ActiveRangeMap>();
  map->membership_epoch = membership_epoch_.load(std::memory_order_acquire);
  map->entries.reserve(range_cnt);
  NodeWrapper& main_node = all_nodes.back();
  main_node.physical_node_id =
      static_cast<uint32_t>(my_config::LastOctetAfterPrefix(
                                my_config::g_xz_config.GetMainNodeIp(),
                                my_config::g_xz_config.GetClusterIpPrefix()) -
                            1);
  main_node.min_user_key_include = "";
  if (options_.client_cnt > 0) {
    main_node.max_user_key_not_include = keys[each_range - 1];
  } else {
    main_node.max_user_key_not_include = "";
  }

  std::string ip = options_.db_rpc_server_ip;
  uint16_t port = options_.db_rpc_server_port;
  std::string server_address = ip + ":" + std::to_string(port);
  main_node.grpc_client_to_db_node =
      grpc_client_cache.GetClientHighParallel(server_address).get();
  map->entries.push_back(
      {0, main_node.physical_node_id, main_node.min_user_key_include,
       main_node.max_user_key_not_include, 0,
       WaitForStartupPeer(main_node.grpc_client_to_db_node), server_address});

  for (int c = 0; c < options_.client_cnt; ++c) {
    all_nodes.emplace_back();
    NodeWrapper& client_node = all_nodes.back();
    client_node.physical_node_id =
        static_cast<uint32_t>(my_config::LastOctetAfterPrefix(
                                  options_.client_rpc_server_ip[c],
                                  my_config::g_xz_config.GetClusterIpPrefix()) -
                              1);

    client_node.min_user_key_include = keys[each_range * (c + 1) - 1];
    client_node.max_user_key_not_include =
        (c == options_.client_cnt - 1) ? "" : keys[each_range * (c + 2) - 1];

    std::string ip = options_.client_rpc_server_ip[c];
    uint16_t port = options_.client_rpc_server_port[c];
    std::string server_address = ip + ":" + std::to_string(port);
    client_node.grpc_client_to_db_node =
        grpc_client_cache.GetClientHighParallel(server_address).get();
    map->entries.push_back(
        {c + 1, client_node.physical_node_id, client_node.min_user_key_include,
         client_node.max_user_key_not_include, 0,
         WaitForStartupPeer(client_node.grpc_client_to_db_node),
         server_address});
  }
  if (spdk_env_ && spdk_env_->GetZookeeperClient()) {
    auto checkpoint =
        std::make_shared<RoutingCheckpointTracker>(*persisted_checkpoint_);
    Status status;
    if (type != kMain) {
      int32_t version;
      status = spdk_env_->GetZookeeperClient()->ReadRoutingCheckpoint(
          checkpoint.get(), &version);
      if (status.IsNotFound()) status = Status::OK();
    }
    if (status.ok() && !checkpoint->entries.empty()) {
      status = map->RestoreCheckpoint(*checkpoint);
    }
    if (status.ok() && type == kMain) {
      checkpoint->entries = map->entries;
      checkpoint->membership_epoch = map->membership_epoch;
      for (const auto& entry : map->entries) {
        auto& ceiling =
            checkpoint->owner_max_issued_epoch[entry.physical_node_id];
        ceiling = std::max(ceiling, entry.shard_epoch);
      }
      windows_.Restore(*checkpoint);
      status = StoreCheckpoint(std::move(checkpoint));
    }
    if (!status.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "startup checkpoint failed:", status.ToString());
      std::abort();
    }
  }
  const auto* own = map->FindNode(versions_->self_node_id_.load());
  assert(own != nullptr);
  {
    MutexLock lock(&mutex_);
    const auto current = CurrentWriterContext();
    {
      MutexLock admission(&current->admission_mu);
      current->shard = std::make_shared<ShardRoutingDelta>(own->RoutingDelta());
    }
    InstallSuperVersionLocked(versions_->current());
  }
  const auto& main = map->entries.front();
  MutexLock lock(&mutex_);
  ready_authority_ = {CurrentAuthorityEpoch(), MainAuthorityState::kReady,
                      main.physical_node_id, main.boot_inc, main.rpc_endpoint};
  PublishActiveRangeMap(std::move(map));
  background_work_finished_signal_.SignalAll();
}

void DBImpl::ChangeActiveComputeNodeCnt(int new_cnt) {
  Status st = CheckActiveComputeNodeCnt(new_cnt, compute_node_topology_cnt_);
  if (!st.ok()) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "ChangeActiveComputeNodeCnt rejected", st.ToString());
    std::abort();
  }
  active_client_cnt.store(new_cnt, std::memory_order_seq_cst);
}

}  // namespace leveldb
