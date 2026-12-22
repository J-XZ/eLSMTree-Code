#include "db/db_impl_internal.h"
#include "db/shard_ranges.h"
#include "db/replica_mem_recovery.h"
#include "db/version_set.h"
#include "gtest/gtest.h"

#include <future>
#include <gsl/gsl>
#include <thread>

namespace leveldb {

struct ReshardWindowTestPeer {
  static void FlushDependencies(const ActiveRangeMap& base) {
    auto next = base;
    next.generation = 15;
    for (size_t i = 1; i < 4; ++i) next.entries[i].writer_generation = 15;
    next.entries[1].max_user_key_not_include =
        next.entries[2].min_user_key_include = "g";
    next.entries[2].max_user_key_not_include =
        next.entries[3].min_user_key_include = "l";
    next.BuildHandoffSources(base.entries, 1, 4);
    auto barrier = DBImpl::ComputeFlushDependencies(base, next, std::nullopt);
    EXPECT_EQ(barrier.waiting_sources_by_receiver,
              (std::map<uint32_t, std::set<uint32_t>>{
                  {31, {31}}, {7, {31, 7}}, {25, {7, 25}}}));
    EXPECT_TRUE(next.entries[1].handoff_sources.empty());
    ASSERT_EQ(next.entries[2].handoff_sources.size(), 1u);
    EXPECT_EQ(next.entries[2].handoff_sources.front().source_node_id, 31u);

    auto removed = base.BuildAfterNodeRemoval(31, 16, 100);
    removed.entries[0].writer_generation = removed.generation;
    auto takeover = DBImpl::ComputeFlushDependencies(base, removed, 31);
    EXPECT_EQ(takeover.waiting_sources_by_receiver,
              (std::map<uint32_t, std::set<uint32_t>>{{19, {19}}}));
  }

  static void CheckBoundary() NO_THREAD_SAFETY_ANALYSIS {
    Options options;
    InternalKeyComparator comparator(BytewiseComparator());
    VersionSet versions("/unused", &options, nullptr, &comparator, nullptr);
    DBImpl::WriterContext old(3);
    old.PublishSequenceFloor(versions, 72);
    old.prepared_successor = std::make_shared<DBImpl::WriterContext>(4);
    old.pending_wal_closes = 1;
    ASSERT_TRUE(old.flush_tokens.Queue(13));
    uint64_t highest = 0;
    ASSERT_TRUE(old.SealAdmission(4, &highest).ok());
    EXPECT_EQ(highest, 72u);
    old.prepared_successor->PublishSequenceFloor(versions, highest);
    EXPECT_EQ(old.prepared_successor->last_visible_sequence.load(), 72u);
    EXPECT_EQ(old.pending_wal_closes, 1u);
    EXPECT_TRUE(old.flush_tokens.Start(13));
    EXPECT_TRUE(old.flush_tokens.Finish(13));
    old.pending_wal_closes = 0;
  }
};

namespace {

ActiveRangeMap Base() {
  ActiveRangeMap map;
  map.entries = {{0, 19, "", "d", 1, 10}, {1, 31, "d", "h", 1, 11},
                 {2, 7, "h", "m", 1, 12}, {3, 25, "m", "p", 1, 13},
                 {4, 3, "p", "t", 1, 14}, {5, 9, "t", "", 1, 15}};
  return map;
}

TEST(ReshardWindow, FlushChainIncludesPureSenderWithoutChangingReadSources) {
  ReshardWindowTestPeer::FlushDependencies(Base());
}

ReshardWindows::Window Start(ReshardWindows& windows,
                             const ActiveRangeMap& base, size_t first,
                             const std::string& boundary) {
  auto plan = base;
  plan.entries[first].max_user_key_not_include = boundary;
  plan.entries[first + 1].min_user_key_include = boundary;
  ReshardWindows::Window w;
  std::lock_guard lock(windows.mu);
  auto status =
      windows.Register(base, base, std::move(plan), first, first + 2, &w);
  if (!status.ok()) return nullptr;
  w->map.previous_generation_ceiling = 97;
  w->map.BuildHandoffSources(base.entries, first, first + 2);
  return w;
}

PublishWriterGenerationArg Decision(ActiveReshardWindow& w,
                                    const ActiveRangeMap& base,
                                    uint32_t owner) {
  WalRetentionByOwner pins;
  for (const auto& e : w.map.entries) {
    if (e.writer_generation == w.map.generation)
      pins[e.physical_node_id] = {e.shard_epoch, 42, 5};
  }
  EXPECT_TRUE(w.BuildRecord(base, pins).ok());
  PublishWriterGenerationArg request;
  *request.mutable_window_record() = w.record;
  request.set_global_cutoff(w.map.previous_generation_ceiling);
  auto* seal = request.mutable_cutoff();
  seal->set_target_generation(w.map.generation);
  seal->set_old_shard_epoch(base.FindNode(owner)->shard_epoch);
  *seal->mutable_target() = w.map.FindNode(owner)->RoutingDelta();
  return request;
}

RoutingCheckpointTracker InitialCheckpoint(const ActiveRangeMap& base) {
  RoutingCheckpointTracker cp;
  cp.entries = base.entries;
  for (const auto& e : base.entries)
    cp.owner_max_issued_epoch[e.physical_node_id] = e.shard_epoch;
  return cp;
}

struct WindowRouteWait {
  RoutingCache routing;
  MainAuthorityRecord authority{6, MainAuthorityState::kReady, 19, 10};
  std::atomic<bool> waiting{false}, frozen{false};
  std::shared_ptr<const RoutingCheckpointTracker> durable;
  GetRoutingTableArg request;
  GetRoutingTableReply reply;
  bool live = true;

  explicit WindowRouteWait(const ActiveRangeMap& map) {
    routing.Store(std::make_shared<ActiveRangeMap>(map));
    const auto& owner = map.entries[1];
    auto* wait = request.mutable_wait_route();
    wait->set_authority_epoch(authority.authority_epoch);
    wait->set_membership_epoch(map.membership_epoch);
    wait->set_observed_routing_version(map.routing_commit_version);
    wait->set_owner_node_id(owner.physical_node_id);
    wait->set_owner_boot_inc(owner.boot_inc);
    wait->set_observed_shard_epoch(owner.shard_epoch);
  }

  DeferredDbWaiters::Waiter Begin() {
    reply.Clear();
    return routing.RoutingTableWaiter(
        request, &reply, XzGrpcDeferredCompletion(nullptr),
        DeferredDbWaiters::Deadline::max(),
        {authority, waiting, frozen, durable,
         [this](uint32_t, uint64_t) { return live; }});
  }
};

TEST(ReshardWindow,
     SealingWaitNeedsDurableCoverageIssuedEpochAndExactOldOwner) {
  auto base = Base();
  ReshardWindows windows;
  auto earlier = Start(windows, base, 3, "q");
  auto window = Start(windows, base, 0, "e");
  ASSERT_TRUE(earlier && window);
  const auto g = window->map.generation;
  const auto target = window->map.entries[1].shard_epoch;
  WindowRouteWait query(base);
  auto* wait = query.request.mutable_wait_route();
  wait->set_min_shard_epoch(target);
  wait->set_target_generation(g);
  auto waiter = query.Begin();
  auto poll = [&] {
    return waiter.PollLocked(Status::OK(), false,
                             std::chrono::steady_clock::now());
  };
  auto cp = InitialCheckpoint(base);
  windows.CaptureIssued(cp);
  auto persist = [&](const RoutingCheckpointTracker& next) {
    std::atomic_store(&query.durable,
                      std::make_shared<const RoutingCheckpointTracker>(next));
  };
  persist(cp);
  ASSERT_TRUE(window->MergeCheckpoint(cp, true).ok());
  ASSERT_TRUE(cp.settled_window_ids.contains(g));
  EXPECT_FALSE(poll());
  for (int i = 0; i < 7; ++i) {
    auto incomplete = cp;
    auto& old = incomplete.entries[1];
    switch (i) {
      case 0:
        incomplete.owner_max_issued_epoch.erase(31);
        break;
      case 1:
        incomplete.owner_max_issued_epoch[31] = target - 1;
        break;
      case 2:
        ++old.physical_node_id;
        break;
      case 3:
        ++old.boot_inc;
        break;
      case 4:
        ++old.shard_epoch;
        break;
      case 5:
        old.min_user_key_include = "c";
        break;
      case 6:
        old.max_user_key_not_include = "i";
        break;
    }
    persist(incomplete);
    EXPECT_FALSE(poll()) << i;
  }
  persist(cp);
  query.live = false;
  EXPECT_FALSE(poll());
  query.live = true;
  auto done = poll();
  ASSERT_TRUE(done && done->ok());
  waiter.complete(*done);
  EXPECT_EQ(query.reply.cancelled_generation(), g);
  EXPECT_EQ(query.reply.authority_epoch(), 6u);
  EXPECT_EQ(query.reply.table().SerializeAsString(),
            base.ToProto().SerializeAsString());
  cp.MarkWindowSettled(earlier->map.generation);
  ASSERT_EQ(cp.settled_prefix_window_id, g);
  persist(cp);
  waiter = query.Begin();
  done = poll();
  ASSERT_TRUE(done && done->ok());
  waiter.complete(*done);
  EXPECT_EQ(query.reply.cancelled_generation(), g);
  wait->set_target_generation(g + 1);
  waiter = query.Begin();
  EXPECT_FALSE(poll());
  ++query.authority.authority_epoch;
  done = poll();
  ASSERT_TRUE(done && done->IsUnavailableView());
  waiter.complete(*done);
  EXPECT_FALSE(query.reply.has_cancelled_generation());
  EXPECT_FALSE(query.reply.has_table());
  EXPECT_EQ(query.reply.authority_epoch(), 7u);
}

TEST(ReshardWindow, UnrelatedProgressDoesNotSatisfyPublishOrExactHistoryWait) {
  auto base = Base();
  ReshardWindows windows;
  auto window = Start(windows, base, 1, "k");
  ASSERT_TRUE(window);
  WindowRouteWait query(base);
  auto* wait = query.request.mutable_wait_route();
  wait->set_min_shard_epoch(window->map.entries[1].shard_epoch);
  auto waiter = query.Begin();
  auto poll = [&] {
    return waiter.PollLocked(Status::OK(), false,
                             std::chrono::steady_clock::now());
  };
  ++base.routing_commit_version;
  query.routing.Store(std::make_shared<ActiveRangeMap>(base));
  EXPECT_FALSE(poll());
  ++base.membership_epoch;
  query.routing.Store(std::make_shared<ActiveRangeMap>(base));
  EXPECT_FALSE(poll());
  auto replacement = base;
  ++replacement.entries[1].boot_inc;
  query.routing.Store(std::make_shared<ActiveRangeMap>(replacement));
  auto replaced = poll();
  ASSERT_TRUE(replaced && replaced->ok());
  waiter.complete(*replaced);
  EXPECT_EQ(query.reply.table().entries(1).boot_inc(),
            replacement.entries[1].boot_inc);
  query.routing.Store(std::make_shared<ActiveRangeMap>(base));
  wait->set_target_generation(window->map.generation);
  waiter = query.Begin();
  EXPECT_FALSE(poll());
  base.ApplyWindow(window->map, {});
  ++base.routing_commit_version;
  query.routing.Store(std::make_shared<ActiveRangeMap>(base));
  auto cp = InitialCheckpoint(base);
  cp.MarkWindowSettled(window->map.generation);
  query.durable = std::make_shared<const RoutingCheckpointTracker>(cp);
  auto done = poll();
  ASSERT_TRUE(done && done->ok());
  waiter.complete(*done);
  EXPECT_FALSE(query.reply.has_cancelled_generation());
  EXPECT_EQ(query.reply.table().entries(1).shard_epoch(),
            wait->min_shard_epoch());

  WindowRouteWait history(base);
  const auto published = base.ToProto();
  ASSERT_EQ(published.entries(1).handoff_sources_size(), 1);
  auto* source = history.request.mutable_wait_route()->mutable_retired_source();
  *source = published.entries(1).handoff_sources(0);
  auto retained = history.Begin();
  EXPECT_FALSE(retained.PollLocked(Status::OK(), false,
                                   std::chrono::steady_clock::now()));
  for (int i = 0; i < 6; ++i) {
    *source = published.entries(1).handoff_sources(0);
    switch (i) {
      case 0:
        source->set_source_node_id(25);
        break;
      case 1:
        source->set_source_boot_inc(123);
        break;
      case 2:
        source->set_old_shard_epoch(0);
        break;
      case 3:
        source->set_min_key_include("i");
        break;
      case 4:
        source->set_max_key_not_include("j");
        break;
      case 5:
        source->set_cutoff_seq(96);
        break;
    }
    auto different = history.Begin();
    auto status = different.PollLocked(Status::OK(), false,
                                       std::chrono::steady_clock::now());
    ASSERT_TRUE(status && status->ok()) << i;
  }
  *source = published.entries(1).handoff_sources(0);
  DeferredDbWaiters queue;
  DeferredDbWaiters::Ready ready;
  queue.Park(std::move(retained));
  queue.TakeReady(Status::OK(), &ready);
  EXPECT_TRUE(ready.empty());
  ASSERT_TRUE(base.FinishShard(31, base.entries[1].shard_epoch));
  history.routing.Store(std::make_shared<ActiveRangeMap>(base));
  queue.TakeReady(Status::OK(), &ready);
  ASSERT_EQ(ready.size(), 1u);
  ready.front().first(ready.front().second);
  EXPECT_EQ(history.reply.table().entries(1).handoff_sources_size(), 0);
  EXPECT_EQ(history.reply.table().entries(1).shard_epoch(),
            published.entries(1).shard_epoch());
  EXPECT_FALSE(history.reply.has_cancelled_generation());
}

TEST(ReshardWindow, StatsLocksRoutingBeforeCoordinatorAndReportsContention) {
  using namespace std::chrono_literals;
  struct RoutingLock : WriteFirstSharedLock {
    std::promise<void> reading;
    void lock_shared() {
      reading.set_value();
      WriteFirstSharedLock::lock_shared();
    }
  } routing;
  RoutingCache cache;
  cache.Store(std::make_shared<ActiveRangeMap>(Base()));
  ReshardWindows windows;
  std::string stats;
  std::unique_lock freeze(routing);
  auto reader = std::async(std::launch::async, [&] {
    return windows.ReadStats(routing, cache, 3, &stats);
  });
  auto started = routing.reading.get_future().wait_for(2s);
  std::unique_lock coordinator(windows.mu, std::try_to_lock);
  freeze.unlock();
  EXPECT_EQ(started, std::future_status::ready);
  EXPECT_TRUE(coordinator.owns_lock());
  EXPECT_EQ(reader.wait_for(2s), std::future_status::ready);
  if (coordinator.owns_lock()) coordinator.unlock();
  ASSERT_TRUE(reader.get());
  EXPECT_EQ(stats, "completed=3 active=1 generation=0");
  WriteFirstSharedLock& normal = routing;
  ASSERT_TRUE(windows.ReadStats(normal, cache, 3, &stats, true));
  EXPECT_EQ(stats, "completed=3 active=1 generation=0");
  ASSERT_TRUE(windows.ReadStats(normal, cache, 3, &stats, false));
  EXPECT_EQ(stats, "completed=3 active=0 generation=0");
}

TEST(ReshardWindow, FreezeInvalidatesPendingWaveAndDrainsUnrelatedWindow) {
  const auto base = Base();
  const auto dag = reshard::BuildDag(base, {6, 1, 1, 1, 1, 1}, 11,
                                     {"e", "i", "n", "p", "t"}, 2);
  ASSERT_EQ(dag.tasks.size(), 3u);
  reshard::DagScheduler scheduler(dag);
  ASSERT_EQ(scheduler.NextReady(), std::vector<size_t>{0});
  ReshardWindows windows;
  auto running = Start(windows, base, 0, "e");
  ASSERT_TRUE(running);
  ASSERT_TRUE(windows.Freeze(25, 7).empty());
  ReshardPlannerState state;
  state.Invalidate();
  state.AbortPendingIfRequested(scheduler);
  ASSERT_TRUE(scheduler.Aborted());
  EXPECT_TRUE(scheduler.Active());
  EXPECT_FALSE(running->paused);
  WriteFirstSharedLock routing;
  uint64_t completed = 0;
  running->published = running->retired = true;
  running->CountCompletion(Status::OK(), routing, completed);
  windows.Release(*running);
  const auto outcome = running->Result(Status::OK()).outcome;
  ASSERT_EQ(outcome, ReshardWindowOutcome::kCompleted);
  scheduler.OnFinished(0, outcome == ReshardWindowOutcome::kCompleted);
  EXPECT_TRUE(scheduler.NextReady().empty());
  EXPECT_FALSE(scheduler.Active());
  EXPECT_EQ(completed, 1u);
}

TEST(ReshardWindow, TakeoverDiscardsReportsAndRestartsSamplingFromZero) {
  RoutingCache cache;
  const auto map = std::make_shared<ActiveRangeMap>(Base());
  cache.Store(map);
  const auto batch = [&](int count, const char* key) {
    ReportClientSamplesArg request;
    for (int i = 0; i < count; ++i) {
      auto* sample = request.add_samples();
      sample->set_node_id(map->entries.front().physical_node_id);
      sample->set_shard_epoch(map->entries.front().shard_epoch);
      sample->set_key(key);
    }
    return request;
  };
  ReshardPlannerState sampling;
  ASSERT_TRUE(sampling.Report(cache, batch(1501, "a")));
  sampling.settling_takeover.store(true);
  EXPECT_FALSE(sampling.Report(cache, batch(1500, "b")));
  EXPECT_EQ(sampling.samples.total, 1u);
  sampling.Reset();
  sampling.settling_takeover.store(false);
  EXPECT_TRUE(sampling.reset_streak_requested);
  EXPECT_FALSE(sampling.Report(cache, batch(1499, "c")));
  ASSERT_TRUE(sampling.Report(cache, batch(1, "c")));
  ASSERT_EQ(sampling.rounds.size(), 1u);
  const auto& pool = sampling.rounds.front().pools.front();
  ASSERT_EQ(pool.size(), 1500u);
  EXPECT_EQ(pool.front().key, "c");
}

TEST(ReshardWindow,
     SettlementDistinguishesCancellationRetryAndIrreversibleFailure) {
  using Outcome = ReshardWindowOutcome;
  ReshardWindows windows;
  auto w = Start(windows, Base(), 0, "e");
  ASSERT_TRUE(w);
  const auto failure = Status::IOError("publish failed");
  EXPECT_EQ(w->Result(failure).outcome, Outcome::kFailedRecoverable);
  const auto cancelled = w->Result(Status::OK());
  EXPECT_TRUE(cancelled.status.ok());
  EXPECT_EQ(cancelled.window_id, w->map.generation);
  EXPECT_EQ(cancelled.outcome, Outcome::kCancelled);
  const auto retry = w->Result(Status::OK(), true);
  EXPECT_EQ(retry.outcome, Outcome::kNeedReplan);
  EXPECT_TRUE(retry.status.IsAborted());
  for (bool* flag : {&w->committed, &w->has_survivor_publish_record,
                     &w->publish_uncertain, &w->published, &w->retired}) {
    *flag = true;
    EXPECT_EQ(w->Result(failure).outcome, Outcome::kFailedCommittedPending);
    *flag = false;
  }
}

TEST(ReshardWindow, DurableFinishCountsOnceAcrossRetiredRetries) {
  using Outcome = ReshardWindowOutcome;
  const auto base = Base();
  ReshardWindows windows;
  auto w = Start(windows, base, 0, "e");
  ASSERT_TRUE(w);
  w->committed = w->published = w->retired = true;
  WriteFirstSharedLock routing;
  uint64_t completed = 0;
  const auto failure = Status::IOError("checkpoint failed");
  w->CountCompletion(failure, routing, completed);
  EXPECT_EQ(completed, 0u);
  EXPECT_EQ(w->Result(failure, true).outcome, Outcome::kFailedCommittedPending);
  EXPECT_EQ(w->Result(Status::OK()).outcome, Outcome::kFailedCommittedPending);
  EXPECT_TRUE(windows.occupied.contains(19));
  auto cp = InitialCheckpoint(base);
  windows.CaptureIssued(cp);
  auto status = w->MergeCheckpoint(cp, false);
  ASSERT_TRUE(status.ok());
  w->CountCompletion(status, routing, completed);
  windows.Release(*w);
  EXPECT_EQ(w->Result(status).outcome, Outcome::kCompleted);
  EXPECT_EQ(w->Result(status, true).outcome, Outcome::kNeedReplan);
  w->CountCompletion(status, routing, completed);
  EXPECT_EQ(completed, 1u);
  ActiveReshardWindow takeover;
  takeover.removed = 31;
  takeover.CountCompletion(status, routing, completed);
  EXPECT_EQ(completed, 1u);
}

TEST(ReshardWindow, NoSpaceRetryLimitDeadlineAndInterruptions) {
  using namespace std::chrono_literals;
  using Clock = std::chrono::steady_clock;
  using Outcome = ReshardWindowOutcome;
  ReshardWindows windows;
  auto w = Start(windows, Base(), 0, "e");
  ASSERT_TRUE(w);
  windows.Release(*w);
  std::atomic<bool> closing{false}, abort_flag{false};
  std::atomic<uint64_t> epoch{7};
  const auto wait = [&](unsigned retries, Clock::time_point deadline) {
    return windows.WaitForSpace(*w, retries, deadline, closing, 7, epoch,
                                &abort_flag);
  };
  const auto deadline = Clock::now() + 5s;
  EXPECT_FALSE(wait(19, deadline));
  auto limit = wait(20, deadline);
  ASSERT_TRUE(limit);
  EXPECT_EQ(limit->outcome, Outcome::kFailedRecoverable);
  EXPECT_TRUE(limit->status.IsNoSpace());
  auto timeout = wait(0, Clock::now());
  ASSERT_TRUE(timeout);
  EXPECT_EQ(timeout->outcome, Outcome::kFailedRecoverable);
  EXPECT_TRUE(timeout->status.IsNoSpace());

  for (auto* stop : {&closing, &w->paused, &abort_flag}) {
    auto waiter =
        std::async(std::launch::async, [&] { return wait(0, deadline); });
    stop->store(true, std::memory_order_release);
    windows.changed.notify_all();
    ASSERT_EQ(waiter.wait_for(1s), std::future_status::ready);
    auto stopped = waiter.get();
    ASSERT_TRUE(stopped);
    EXPECT_EQ(stopped->outcome, Outcome::kCancelled);
    EXPECT_EQ(stopped->window_id, w->map.generation);
    stop->store(false);
  }
  windows.frozen.insert(31);
  auto frozen = wait(0, deadline);
  ASSERT_TRUE(frozen);
  EXPECT_EQ(frozen->outcome, Outcome::kCancelled);
  windows.frozen.clear();
  ++epoch;
  auto changed = wait(0, deadline);
  ASSERT_TRUE(changed);
  EXPECT_EQ(changed->outcome, Outcome::kCancelled);
}

TEST(ReshardWindow, TakeoverCancelsUnwitnessedAndReplaysPartialPublication) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows windows;
  windows.Restore(cp);
  auto published = Start(windows, base, 0, "f");
  auto finished = Start(windows, base, 2, "n");
  auto sealed = Start(windows, base, 4, "s");
  ASSERT_TRUE(published && finished && sealed);
  published->map.routing_commit_version = 8;
  finished->map.routing_commit_version = 9;
  PublishRecords records;
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*published, base, 31), 31, 11)
          .ok());
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*finished, base, 7), 7, 12).ok());
  windows.CaptureIssued(cp);
  finished->retired = true;
  ASSERT_TRUE(finished->MergeCheckpoint(cp, false).ok());
  ActiveRangeMap routing;
  WalRetentionByOwner pins;
  MainAuthorityRecord replacement{2, MainAuthorityState::kRecovering, 19, 20,
                                  "main"};
  ASSERT_TRUE(
      AdjudicateWindows(cp, records, {19, 10}, replacement, routing, pins)
          .ok());
  EXPECT_EQ(routing.entries.front().boot_inc, 20u);
  EXPECT_EQ(routing.routing_commit_version, 9u);
  EXPECT_EQ(routing.entries[0].max_user_key_not_include, "f");
  EXPECT_EQ(routing.entries[2].max_user_key_not_include, "n");
  EXPECT_EQ(routing.entries[4].max_user_key_not_include, "t");
  EXPECT_FALSE(routing.entries[0].handoff_sources.empty());
  EXPECT_TRUE(routing.entries[2].handoff_sources.empty());
  EXPECT_EQ(pins.size(), 1u);
  EXPECT_FALSE(pins.contains(19));
  EXPECT_EQ(pins.at(31), (WalRetentionPin{2, 42, 5}));
  EXPECT_FALSE(cp.IsWindowCovered(1));
  EXPECT_TRUE(cp.IsWindowCovered(2));
  EXPECT_TRUE(cp.IsWindowCovered(3));
  RoutingCheckpointTracker durable;
  ASSERT_TRUE(durable.Decode(cp.Encode()).ok());
  EXPECT_EQ(durable.inherited_sequence_floor.at(19), 97u);
  auto reopened = base;
  reopened.membership_epoch = 3;
  reopened.entries[0].boot_inc = 30;
  ASSERT_EQ(durable.membership_epoch, 2u);
  ASSERT_TRUE(reopened.RestoreCheckpoint(durable).ok());
  EXPECT_EQ(reopened.membership_epoch, 3u);
  EXPECT_EQ(reopened.entries[0].boot_inc, 30u);
  EXPECT_EQ(reopened.entries[0].max_user_key_not_include, "f");
  EXPECT_EQ(reopened.entries[2].max_user_key_not_include, "n");
  EXPECT_EQ(reopened.routing_commit_version, 9u);
  ReshardWindows restored;
  restored.Restore(durable);
  auto retry = Start(restored, routing, 4, "s");
  ASSERT_TRUE(retry);
  EXPECT_GT(retry->map.entries[4].shard_epoch,
            sealed->map.entries[4].shard_epoch);
}

TEST(ReshardWindow, TakeoverOrdersWitnessesByCommitAndRejectsConflicts) {
  auto base = Base();
  ReshardWindows windows;
  auto cp = InitialCheckpoint(base);
  windows.Restore(cp);
  auto a = Start(windows, base, 0, "b");
  auto b = Start(windows, base, 2, "n");
  ASSERT_TRUE(a && b);
  a->map.routing_commit_version = 8;
  b->map.routing_commit_version = 7;
  PublishRecords records;
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*a, base, 31), 31, 11).ok());
  ASSERT_TRUE(RetainPublishRecord(records, Decision(*b, base, 7), 7, 12).ok());
  windows.CaptureIssued(cp);
  ActiveRangeMap routing;
  WalRetentionByOwner pins;
  MainAuthorityRecord replacement{2, MainAuthorityState::kRecovering, 23, 21,
                                  "standby"};
  records.at(1).set_routing_commit_version(7);
  EXPECT_TRUE(
      AdjudicateWindows(cp, records, {19, 10}, replacement, routing, pins)
          .IsCorruption());
  records.at(1).set_routing_commit_version(8);
  ASSERT_TRUE(
      AdjudicateWindows(cp, records, {19, 10}, replacement, routing, pins)
          .ok());
  EXPECT_EQ(routing.routing_commit_version, 8u);
  EXPECT_EQ(pins.size(), 3u);
  EXPECT_EQ(routing.entries[0].max_user_key_not_include, "b");
  EXPECT_EQ(routing.entries[0].physical_node_id, 23u);
  EXPECT_FALSE(pins.contains(19));
  EXPECT_FALSE(pins.contains(23));
  EXPECT_EQ(cp.inherited_sequence_floor.at(23), 97u);
  EXPECT_TRUE(routing.entries[1].handoff_sources.empty());
  EXPECT_EQ(routing.entries[2].max_user_key_not_include, "n");
  EXPECT_FALSE(routing.entries[2].handoff_sources.empty());
}

TEST(ReshardWindow, TakeoverRetainsFollowerHistoryUntilSettlement) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows windows;
  windows.Restore(cp);
  auto w = Start(windows, base, 0, "f");
  ASSERT_TRUE(w);
  w->map.routing_commit_version = 7;
  PublishRecords records;
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*w, base, 31), 31, 11).ok());
  windows.CaptureIssued(cp);
  ActiveRangeMap routing;
  WalRetentionByOwner pins;
  MainAuthorityRecord replacement{2, MainAuthorityState::kRecovering, 23, 21,
                                  "standby"};
  ASSERT_TRUE(
      AdjudicateWindows(cp, records, {19, 10}, replacement, routing, pins)
          .ok());
  ASSERT_EQ(pins.size(), 1u);
  EXPECT_EQ(pins.at(31), (WalRetentionPin{2, 42, 5}));
  ASSERT_EQ(routing.entries[0].handoff_sources.size(), 1u);
  EXPECT_EQ(routing.entries[0].handoff_sources.front().source_node_id, 31u);
  EXPECT_TRUE(cp.entries[0].handoff_sources.empty());
  EXPECT_FALSE(cp.IsWindowCovered(w->map.generation));

  ActiveReshardWindow survivor;
  survivor.map.generation = w->map.generation;
  survivor.map.entries.push_back(*routing.FindNode(31));
  survivor.ReleasePins(pins);
  EXPECT_TRUE(pins.empty());
  ASSERT_TRUE(routing.FinishShard(23, 2));
  EXPECT_TRUE(routing.entries[0].handoff_sources.empty());
  survivor.retired = true;
  ASSERT_TRUE(survivor.MergeCheckpoint(cp, false).ok());
  RoutingCheckpointTracker durable;
  ASSERT_TRUE(durable.Decode(cp.Encode()).ok());
  EXPECT_TRUE(durable.IsWindowCovered(w->map.generation));
  EXPECT_EQ(durable.entries[0].physical_node_id, 23u);
  EXPECT_EQ(durable.entries[0].max_user_key_not_include, "f");
}

TEST(ReshardWindow, SecondTakeoverReplaysOnlyMatchingUnsettledWitness) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows windows;
  windows.Restore(cp);
  auto w = Start(windows, base, 0, "f");
  ASSERT_TRUE(w);
  w->map.routing_commit_version = 7;
  PublishRecords records;
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*w, base, 31), 31, 11).ok());
  windows.CaptureIssued(cp);
  ProcessIdentity previous{19, 10};
  for (const ProcessIdentity next :
       {ProcessIdentity{23, 21}, {19, 22}, {19, 23}}) {
    MainAuthorityRecord replacement{
        next.boot_inc, MainAuthorityState::kRecovering, next.physical_node_id,
        next.boot_inc, "standby"};
    ActiveRangeMap routing;
    WalRetentionByOwner pins;
    ASSERT_TRUE(
        AdjudicateWindows(cp, records, previous, replacement, routing, pins)
            .ok());
    ASSERT_EQ(routing.entries.front().handoff_sources.size(), 1u);
    EXPECT_EQ(routing.entries.front().handoff_sources.front().source_node_id,
              31u);
    EXPECT_EQ(routing.entries.front().physical_node_id, next.physical_node_id);
    EXPECT_EQ(pins.size(), 1u);
    EXPECT_FALSE(cp.IsWindowCovered(w->map.generation));
    previous = next;
  }
  records.begin()->second.mutable_participants(1)->set_new_min_key("g");
  ActiveRangeMap routing;
  WalRetentionByOwner pins;
  MainAuthorityRecord next{24, MainAuthorityState::kRecovering, 19, 24,
                           "standby"};
  EXPECT_TRUE(AdjudicateWindows(cp, records, previous, next, routing, pins)
                  .IsCorruption());
}

TEST(ReshardWindow, TakeoverNeverReusesPreparedEpoch) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows before;
  before.Restore(cp);
  auto pending = Start(before, base, 0, "f");
  ASSERT_TRUE(pending);
  before.CaptureIssued(cp);
  for (const auto id : {19u, 23u}) {
    auto durable = cp;
    MainAuthorityRecord replacement{2, MainAuthorityState::kRecovering, id, 20,
                                    "main"};
    ActiveRangeMap routing;
    WalRetentionByOwner pins;
    ASSERT_TRUE(
        AdjudicateWindows(durable, {}, {19, 10}, replacement, routing, pins)
            .ok());
    EXPECT_TRUE(pins.empty());
    EXPECT_EQ(routing.entries[0].max_user_key_not_include, "d");
    EXPECT_TRUE(durable.IsWindowCovered(pending->map.generation));
    ReshardWindows after;
    after.Restore(durable);
    auto next = Start(after, routing, 0, "f");
    ASSERT_TRUE(next);
    EXPECT_GT(next->map.entries[0].shard_epoch,
              pending->map.entries[0].shard_epoch);
    EXPECT_GT(next->map.generation, pending->map.generation);
  }
}

TEST(ReshardWindow, ReadyAuthorityAndBootSpecificWait) {
  MainAuthorityRecord authority{1, MainAuthorityState::kReady, 19, 10, "main"};
  GetMainAuthorityArg request;
  GetMainAuthorityReply reply;
  ASSERT_TRUE(ReadMainAuthority(authority, false, request, &reply)->ok());
  EXPECT_TRUE(reply.ready());
  EXPECT_EQ(reply.main_boot_inc(), 10u);
  reply.Clear();
  request.set_wait_ready(true);
  request.set_wait_old_node_id(19);
  request.set_wait_old_boot_inc(10);
  request.set_min_authority_epoch(2);
  bool frozen = false;
  DeferredDbWaiters deferred;
  DeferredDbWaiters::Ready ready;
  deferred.Park({.poll_locked =
                     [&] {
                       return ReadMainAuthority(authority, frozen, request,
                                                &reply);
                     },
                 .complete = [](const Status& s) { EXPECT_TRUE(s.ok()); }});
  authority.state = MainAuthorityState::kRecovering;
  authority.authority_epoch = 2;
  authority.main_boot_inc = 11;
  deferred.TakeReady(Status::OK(), &ready);
  EXPECT_TRUE(ready.empty());
  authority.state = MainAuthorityState::kReady;
  frozen = true;
  deferred.TakeReady(Status::OK(), &ready);
  EXPECT_TRUE(ready.empty());
  frozen = false;
  deferred.TakeReady(Status::OK(), &ready);
  ASSERT_EQ(1u, ready.size());
  ready.front().first(ready.front().second);
  EXPECT_EQ(reply.main_boot_inc(), 11u);
  EXPECT_EQ(reply.authority_epoch(), 2u);
  EXPECT_EQ(reply.main_rpc_endpoint(), "main");
  auto map = Base();
  GetRoutingTableArg wait;
  wait.set_wait_dead_node_id(19);
  wait.set_wait_dead_boot_inc(10);
  EXPECT_FALSE(map.WaitForDeadNode(wait));
  map.entries.front().boot_inc = 11;
  ASSERT_TRUE(map.WaitForDeadNode(wait)->ok());
  EXPECT_EQ(map.ToProto().entries(0).boot_inc(), 11u);
}

TEST(ReshardWindow, MainTakeoverSequenceFloor) {
  OwnerSequenceHistory history;
  history.inherited_sequence_floor[19] = 80;
  history.max_installed_sequence[19] = 75;
  EXPECT_EQ(80u, history.TakeoverFloor(19, 70));
  history.max_installed_sequence[19] = 83;
  EXPECT_EQ(83u, history.TakeoverFloor(19, 70));
  EXPECT_EQ(89u, history.TakeoverFloor(19, 89));
}

TEST(ReshardWindow, SealDispatchesAllRemotesBeforeLocalAndReducesCutoff) {
  ActiveReshardWindow window;
  window.map = Base();
  auto participants = std::span(window.map.entries).subspan(1, 3);
  window.seals.resize(window.map.entries.size());
  for (const auto& e : participants) {
    window.seals[e.node_index].set_old_shard_epoch(e.physical_node_id);
  }
  for (const auto& scenario :
       {std::pair{31u, 10u}, {7u, 200u}, {25u, 10u}, {19u, 10u}}) {
    const auto main = scenario.first;
    SCOPED_TRACE(main);
    std::vector<uint32_t> launched, joined;
    bool local = false;
    uint64_t boundary = scenario.second;
    auto status = window.SealParticipants(
        participants, main,
        [&](uint32_t node) -> std::optional<uint64_t> {
          if (std::ranges::find(launched, node) != launched.end()) {
            EXPECT_EQ(local, main != 19);
            EXPECT_EQ(launched.size(), main == 19 ? 3u : 2u);
            joined.push_back(node);
          }
          return window.map.FindNode(node)->boot_inc;
        },
        [&](const auto& entry, const auto& cutoff) {
          EXPECT_FALSE(local);
          EXPECT_NE(entry.physical_node_id, main);
          EXPECT_EQ(cutoff.old_shard_epoch(), entry.physical_node_id);
          launched.push_back(entry.physical_node_id);
          auto call = std::make_unique<
              AsyncClientCallBaseWithType<SealShardEpochReply>>();
          call->rep_.reply.set_highest_assigned(100 + entry.physical_node_id);
          call->Done();
          return call;
        },
        [&](const auto& cutoff, uint64_t* highest) {
          EXPECT_EQ(launched.size(), 2u);
          EXPECT_TRUE(joined.empty());
          EXPECT_EQ(cutoff.old_shard_epoch(), main);
          local = true;
          *highest = 100 + main;
          return Status::OK();
        },
        &boundary);
    EXPECT_TRUE(status.ok());
    EXPECT_EQ(local, main != 19);
    std::vector<uint32_t> expected{31, 7, 25};
    std::erase(expected, main);
    EXPECT_EQ(launched, expected);
    EXPECT_EQ(joined, expected);
    EXPECT_EQ(boundary, std::max(scenario.second, 131u));
  }
}

TEST(ReshardWindow, FailedSealDrainsEveryLaunchedCallBeforeReturningToCancel) {
  struct PendingSeal : AsyncClientCallBaseWithType<SealShardEpochReply> {
    std::function<void()> on_wait;
    void Wait() {
      on_wait();
      Done();
    }
  };
  ActiveReshardWindow window;
  window.map = Base();
  window.seals.resize(window.map.entries.size());
  for (const std::string failure :
       {"local", "transport", "remote", "replaced"}) {
    SCOPED_TRACE(failure);
    std::vector<uint32_t> launched, waited;
    bool local = false;
    uint64_t boundary = 72;
    const auto status = window.SealParticipants(
        window.map.entries, 19,
        [&](uint32_t node) -> std::optional<uint64_t> {
          if (node == 7 || (local && node == 3)) return std::nullopt;
          if (local && node == 31 && failure == "replaced") return 99;
          return window.map.FindNode(node)->boot_inc;
        },
        [&](const auto& entry, const auto&) {
          auto call = std::make_unique<PendingSeal>();
          const auto node = entry.physical_node_id;
          launched.push_back(node);
          call->on_wait = [&, node] {
            EXPECT_TRUE(local);
            waited.push_back(node);
          };
          if (node == 31 && failure == "transport")
            call->rep_.status =
                grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "timeout");
          if (node == 31 && failure == "remote")
            call->rep_.reply.set_status(
                Status::InvalidArgument("seal").Encode());
          if (node == 3) call->rep_.reply.set_highest_assigned(999);
          return call;
        },
        [&](const auto&, uint64_t*) {
          local = true;
          EXPECT_EQ(launched, (std::vector<uint32_t>{31, 25, 3, 9}));
          return failure == "local" ? Status::InvalidArgument("local seal")
                                    : Status::OK();
        },
        &boundary);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(waited, launched);
    EXPECT_EQ(boundary, 72u);
  }
}

TEST(ReshardWindow, ExternalPublicationRequiresSurvivorWithOrWithoutMain) {
  const auto base = Base();
  for (uint32_t main : {19u, 7u}) {
    ReshardWindows windows;
    auto w = Start(windows, base, 0, "f");
    ASSERT_TRUE(w);
    PublishRecords records;
    bool opened = false;
    auto open = [&](const auto&) {
      EXPECT_TRUE(records.contains(w->map.generation));
      opened = true;
      return Status::OK();
    };
    auto no_zk = [] {
      ADD_FAILURE();
      return Status::IOError("unexpected ZK");
    };
    EXPECT_FALSE(
        w->PublishInOrder(main, [] { return Status::OK(); }, no_zk, open).ok());
    EXPECT_FALSE(opened);
    EXPECT_FALSE(w->committed);
    ASSERT_TRUE(windows
                    .Close(
                        [&](auto& cancelled) {
                          windows.Release(cancelled);
                          return Status::OK();
                        },
                        [](auto&) {
                          return Status::IOError("unexpected roll forward");
                        })
                    .ok());
    EXPECT_TRUE(windows.active.empty());

    w = Start(windows, base, 0, "f");
    ASSERT_TRUE(w);
    auto request = Decision(*w, base, 31);
    ASSERT_EQ(request.window_record().participants_size(), 2);
    EXPECT_EQ(request.window_record().participants(0).handoff_sources_size(),
              1);
    EXPECT_EQ(
        request.window_record().participants(1).wal_retention_storage_epoch(),
        42u);
    auto ack = [&] {
      EXPECT_FALSE(opened);
      auto status = RetainPublishRecord(records, request, 31, 11);
      if (status.ok()) w->has_survivor_publish_record = true;
      return status;
    };
    EXPECT_FALSE(w->PublishInOrder(
                      main,
                      [&] {
                        EXPECT_TRUE(ack().ok());
                        return Status::Aborted("incomplete phase");
                      },
                      no_zk, open)
                     .ok());
    EXPECT_TRUE(w->committed);
    EXPECT_FALSE(opened);
    ASSERT_TRUE(w->PublishInOrder(main, ack, no_zk, open).ok());
    EXPECT_EQ(opened, main == 19);
    EXPECT_TRUE(records.contains(w->map.generation));
    EXPECT_TRUE(windows
                    .Close([](auto&) { return Status::IOError("rollback"); },
                           [](auto&) { return Status::OK(); })
                    .ok());
  }
}

TEST(ReshardWindow, SoleMainTakeoverPersistsBeforeOpening) {
  const auto base = Base();
  ReshardWindows windows;
  auto cp = InitialCheckpoint(base);
  windows.Restore(cp);
  windows.frozen.insert(31);
  ReshardWindows::Window w;
  ASSERT_TRUE(
      windows
          .Register(base, base, base.BuildAfterNodeRemoval(31, 0, 72), 0, 1, &w)
          .ok());
  windows.CaptureIssued(cp);
  auto request = Decision(*w, base, 19);
  EXPECT_TRUE(request.window_record().has_removed_node());
  EXPECT_EQ(request.window_record().removed_node_id(), 31u);
  std::string durable;
  bool opened = false;
  auto open = [&](const auto&) {
    RoutingCheckpoint restored;
    EXPECT_TRUE(restored.Decode(durable).ok());
    EXPECT_EQ(restored.entries.size(), base.entries.size() - 1);
    if (!restored.entries.empty())
      EXPECT_EQ(restored.entries.front().max_user_key_not_include, "h");
    opened = true;
    return Status::OK();
  };
  auto no_remote = [] {
    ADD_FAILURE();
    return Status::IOError("unexpected RPC");
  };
  EXPECT_FALSE(w->PublishInOrder(
                    19, no_remote,
                    [] { return Status::IOError("failed checkpoint"); }, open)
                   .ok());
  EXPECT_FALSE(opened);
  ASSERT_TRUE(w->PublishInOrder(
                   19, no_remote,
                   [&] {
                     auto status = w->MergeCheckpoint(cp, false);
                     if (status.ok()) durable = cp.Encode();
                     return status;
                   },
                   open)
                  .ok());
  EXPECT_TRUE(opened);
  EXPECT_FALSE(cp.IsWindowCovered(1));
  w->retired = true;
  ASSERT_TRUE(w->MergeCheckpoint(cp, false).ok());
  EXPECT_TRUE(cp.IsWindowCovered(1));
}

TEST(ReshardWindow, OutOfOrderFinishPrunesOnlyDurableCoverage) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows windows;
  windows.Restore(cp);
  auto one = Start(windows, base, 0, "f");
  auto two = Start(windows, base, 2, "n");
  ASSERT_TRUE(one && two);
  PublishRecords records;
  auto first = Decision(*one, base, 31);
  ASSERT_TRUE(RetainPublishRecord(records, first, 31, 11).ok());
  ASSERT_TRUE(
      RetainPublishRecord(records, Decision(*two, base, 7), 7, 12).ok());
  windows.CaptureIssued(cp);
  two->retired = true;
  ASSERT_TRUE(two->MergeCheckpoint(cp, false).ok());
  RoutingCheckpointTracker durable;
  ASSERT_TRUE(durable.Decode(cp.Encode()).ok());
  EXPECT_EQ(durable.settled_prefix_window_id, 0u);
  EXPECT_EQ(durable.settled_window_ids, std::set<uint64_t>{2});
  EXPECT_EQ(durable.entries[0].max_user_key_not_include, "d");
  EXPECT_EQ(durable.entries[2].max_user_key_not_include, "n");
  EXPECT_FALSE(durable.IsWindowCovered(1));
  EXPECT_TRUE(durable.IsWindowCovered(2));
  // Replay the next publication on the same participant before it learns W1
  // coverage.
  auto next = one->map;
  next.ApplyWindow(two->map, std::nullopt);
  for (auto& entry : next.entries) entry.handoff_sources.clear();
  windows.Release(*one);
  windows.Release(*two);
  auto three = Start(windows, next, 0, "e");
  ASSERT_TRUE(three);
  auto later = Decision(*three, next, 31);
  for (auto id : durable.settled_window_ids)
    later.add_checkpoint_covered_windows(id);
  ASSERT_TRUE(RetainPublishRecord(records, later, 31, 11).ok());
  EXPECT_TRUE(records.contains(3));
  EXPECT_FALSE(records.contains(2));
  ASSERT_TRUE(records.contains(1));
  EXPECT_EQ(records.at(1).SerializeAsString(),
            first.window_record().SerializeAsString());
  one->retired = true;
  ASSERT_TRUE(one->MergeCheckpoint(durable, false).ok());
  EXPECT_EQ(durable.settled_prefix_window_id, 2u);
  EXPECT_TRUE(durable.settled_window_ids.empty());
  EXPECT_EQ(durable.entries[0].max_user_key_not_include, "f");
  EXPECT_EQ(durable.entries[2].max_user_key_not_include, "n");
  FinishAndRetireShardEpochArg finish;
  finish.set_checkpoint_covered_prefix(durable.settled_prefix_window_id);
  PrunePublishRecords(records, finish);
  EXPECT_EQ(records.size(), 1u);
  EXPECT_TRUE(records.contains(3));
}

TEST(ReshardWindow, CancelledEpochSurvivesCheckpointRestart) {
  const auto base = Base();
  auto cp = InitialCheckpoint(base);
  ReshardWindows windows;
  windows.Restore(cp);
  auto w = Start(windows, base, 0, "f");
  ASSERT_TRUE(w);
  windows.CaptureIssued(cp);
  ASSERT_TRUE(w->MergeCheckpoint(cp, true).ok());
  RoutingCheckpointTracker loaded;
  ASSERT_TRUE(loaded.Decode(cp.Encode()).ok());
  EXPECT_TRUE(loaded.IsWindowCovered(1));
  EXPECT_EQ(loaded.entries.front().max_user_key_not_include, "d");
  ReshardWindows reopened;
  reopened.Restore(loaded);
  auto next = Start(reopened, base, 0, "e");
  ASSERT_TRUE(next);
  EXPECT_GT(next->map.generation, w->map.generation);
  EXPECT_GT(next->map.FindNode(19)->shard_epoch,
            w->map.FindNode(19)->shard_epoch);
}

TEST(ReshardWindow, ShutdownDuringPrepareSealPublishAndOldWriterFlush) {
  for (const std::string phase :
       {"prepare", "seal", "publish", "old-writer-flush"}) {
    SCOPED_TRACE(phase);
    ReshardWindows windows;
    auto w = Start(windows, Base(), 0, "e");
    ASSERT_TRUE(w);
    w->committed = phase == "publish" || phase == "old-writer-flush";
    w->published = phase == "old-writer-flush";
    windows.workers = 1;
    RpcAdmission gate;
    ASSERT_TRUE(gate.Enter());
    ASSERT_TRUE(gate.Enter());
    DeferredDbWaiters deferred;
    auto map = Base();
    GetRoutingTableArg request;
    request.set_wait_dead_node_id(31);
    request.set_wait_dead_boot_inc(11);
    auto finish = [&](const Status& status) {
      EXPECT_TRUE(status.IsAborted());
      gate.Leave();
    };
    deferred.Park({.poll_locked = [&] { return map.WaitForDeadNode(request); },
                   .complete = finish,
                   .external = true});
    if (phase == "seal") {
      ASSERT_TRUE(gate.Enter());
      deferred.Park(
          {.poll_locked =
               [] { return WaitForShardOpen(ShardAdmission::kSealing); },
           .complete = finish,
           .external = true});
    }
    bool synced = false;
    deferred.Park(
        {.poll_locked = [&]() -> std::optional<Status> {
           if (!gate.Drained()) return std::nullopt;
           return Status::OK();
         },
         .complete = [&](const Status& status) { synced = status.ok(); }});
    DeferredDbWaiters::Ready initial;
    deferred.TakeReady(Status::OK(), &initial);
    ASSERT_TRUE(initial.empty());
    std::promise<void> cancelled, settled;
    auto close = std::async(std::launch::async, [&] {
      gate.Freeze();
      DeferredDbWaiters::Ready ready;
      deferred.TakeReady(Status::OK(), &ready, gate.Frozen());
      for (auto& [done, status] : ready) done(status);
      cancelled.set_value();
      auto status = windows.Close(
          [&](auto& pending) {
            EXPECT_FALSE(pending.committed);
            windows.Release(pending);
            return Status::OK();
          },
          [&](const auto& pending) {
            EXPECT_TRUE(pending->committed);
            EXPECT_EQ(pending->published, phase == "old-writer-flush");
            pending->published = true;
            return ReshardWindows::Settle(
                {pending}, {}, std::nullopt, [](auto&) { return Status::OK(); },
                [] { return 19; },
                [](const auto&, uint64_t target) {
                  EXPECT_EQ(target, 19u);
                  return Status::OK();
                },
                [&](auto& complete) {
                  windows.Release(complete);
                  return Status::OK();
                });
          });
      settled.set_value();
      gate.Drain();
      ready.clear();
      deferred.TakeReady(Status::OK(), &ready, gate.Frozen());
      for (auto& [done, result] : ready) done(result);
      return status;
    });
    cancelled.get_future().wait();
    EXPECT_FALSE(gate.Enter());
    EXPECT_FALSE(deferred.empty());
    EXPECT_FALSE(synced);
    {
      std::lock_guard lock(windows.mu);
      EXPECT_EQ(windows.active.size(), 1u);
      --windows.workers;
      windows.changed.notify_all();
    }
    settled.get_future().wait();
    EXPECT_TRUE(windows.active.empty());
    EXPECT_FALSE(gate.Drained());
    gate.Leave();
    EXPECT_TRUE(close.get().ok());
    EXPECT_TRUE(synced);
    EXPECT_TRUE(deferred.empty());
    EXPECT_TRUE(gate.Drained());
  }
}

TEST(ReshardWindow, ConcurrentFinishAndCancelAreLocal) {
  ReshardWindows windows;
  auto map = Base();
  auto a = Start(windows, map, 0, "e");
  ASSERT_TRUE(a);
  map.ApplyWindow(a->map, {});
  ASSERT_FALSE(map.entries[0].handoff_sources.empty());
  ASSERT_FALSE(Start(windows, map, 1, "i"));
  WalRetentionByOwner pins;
  ASSERT_TRUE(PinWalRetention(pins, {{19, 2}, {31, 2}}, 4, 5).ok());
  std::promise<void> flushing, resume;
  auto release = resume.get_future();
  std::thread slow([&] {
    EXPECT_TRUE(ReshardWindows::Settle(
                    {a}, {}, std::nullopt,
                    [&](auto&) {
                      flushing.set_value();
                      release.wait();
                      return Status::OK();
                    },
                    [] { return 71; },
                    [](const auto&, uint64_t) { return Status::OK(); },
                    [&](auto& w) {
                      EXPECT_TRUE(map.FinishShard(19, 2));
                      windows.Release(w);
                      return Status::OK();
                    })
                    .ok());
  });
  flushing.get_future().wait();
  auto join = gsl::finally([&] {
    resume.set_value();
    slow.join();
  });
  auto b = Start(windows, map, 2, "n");
  auto c = Start(windows, map, 4, "u");
  ASSERT_TRUE(b && c);
  ASSERT_TRUE(PinWalRetention(pins, {{3, 2}, {9, 2}}, 4, 5).ok());
  c->ReleasePins(pins);
  windows.Release(*c);
  EXPECT_EQ(pins.size(), 2u);
  EXPECT_TRUE(pins.contains(19) && pins.contains(31));
  map.ApplyWindow(b->map, {});
  ASSERT_TRUE(map.FinishShard(7, 2));
  windows.Release(*b);
  EXPECT_EQ(windows.occupied.size(), 2u);
  EXPECT_TRUE(windows.occupied.contains(19));
  EXPECT_EQ(FindRangeOwner(map.entries, "m")->physical_node_id, 7u);
  EXPECT_FALSE(map.entries[0].handoff_sources.empty());
}

TEST(ReshardWindow, FreezeCancelsBeforeCompletingPartialPublication) {
  auto map = Base();
  ReshardWindows windows;
  auto partial = Start(windows, map, 2, "n");
  auto preparing = Start(windows, map, 0, "e");
  auto other = Start(windows, map, 4, "u");
  ASSERT_TRUE(partial && preparing && other);
  partial->committed = true;
  auto related = windows.Freeze(7, 31);
  EXPECT_FALSE(other->paused);
  ASSERT_TRUE(ReshardWindows::PrepareFailure(
                  related,
                  [&](auto& w) {
                    EXPECT_EQ(&w, preparing.get());
                    windows.Release(w);
                    return Status::OK();
                  },
                  [&](auto& w) {
                    EXPECT_FALSE(windows.occupied.contains(31));
                    EXPECT_TRUE(windows.occupied.contains(7));
                    EXPECT_EQ(&w, partial.get());
                    map.ApplyWindow(w.map, {});
                    return Status::OK();
                  })
                  .ok());
  ASSERT_EQ(related.size(), 1u);
  EXPECT_EQ(FindRangeOwner(map.entries, "m")->physical_node_id, 7u);
  EXPECT_TRUE(windows.occupied.contains(9));
  auto stale = map;
  stale.entries[0].boot_inc++;
  ReshardWindows::Window invalid;
  EXPECT_FALSE(windows.Register(map, stale, stale, 0, 1, &invalid).ok());
  EXPECT_FALSE(windows.occupied.contains(19));
}

TEST(ReshardWindow, DeadRecipientRecoversBeforeTakeover) {
  auto map = Base();
  ReshardWindows windows;
  auto ab = Start(windows, map, 1, "k");
  auto de = Start(windows, map, 3, "q");
  ASSERT_TRUE(ab && de);
  ab->committed = ab->published = true;
  map.ApplyWindow(ab->map, {});
  OwnerSequenceHistory history;
  history.Publish(ab->map);
  ASSERT_EQ(map.entries[1].handoff_sources.front().source_node_id, 7u);
  auto related = windows.Freeze(31, 19);
  ASSERT_EQ(related.size(), 1u);
  EXPECT_TRUE(ab->paused);
  EXPECT_FALSE(de->paused);
  ASSERT_TRUE(ReshardWindows::PrepareFailure(
                  related,
                  [](auto&) {
                    return Status::Aborted("published window was cancelled");
                  },
                  [](auto&) {
                    return Status::Aborted(
                        "already published window republished");
                  })
                  .ok());
  map.ApplyWindow(de->map, {});
  EXPECT_TRUE(map.FinishShard(25, 2));
  windows.Release(*de);
  EXPECT_EQ(FindRangeOwner(map.entries, "p")->physical_node_id, 25u);
  GetRoutingTableArg wait;
  wait.set_wait_dead_node_id(31);
  wait.set_wait_dead_boot_inc(11);
  EXPECT_FALSE(map.WaitForDeadNode(wait));

  InternalKeyComparator comparator(BytewiseComparator());
  auto* installed = new MemTable(comparator);
  installed->Ref();
  auto cleanup = gsl::finally([&] { installed->Unref(); });
  ReplicaMemHarvestMerger merger;
  const ReplicaMemHarvestMerger::GroupKey key{31, 3, 5, 11};
  WriteBatch batch;
  batch.Put("f", "B");
  WriteBatchInternal::SetSequence(&batch, 83);
  auto bytes = WriteBatchInternal::Contents(&batch);
  std::string frame;
  PutFixed64(&frame, 1);
  PutFixed32(&frame, bytes.size());
  frame.append(bytes.data(), bytes.size());
  ASSERT_TRUE(merger.Ingest(key, 19, 1, frame, 1, {2, 99}).ok());
  uint64_t recovered = 0;
  ASSERT_TRUE(merger.ReplayPrefix(key, installed, &recovered).ok());
  ASSERT_EQ(recovered, 83u);
  std::vector<std::string> phases;
  auto status = ReshardWindows::Settle(
      related, windows.frozen, 31,
      [&](auto&) {
        phases.push_back("flush");
        installed->Add(90, kTypeValue, "i", "A");
        return Status::OK();
      },
      [&] {
        phases.push_back("pin");
        return 142;
      },
      [&](const auto& nodes, uint64_t target) {
        phases.push_back("catchup");
        EXPECT_EQ(nodes, (std::set<uint32_t>{7, 19}));
        EXPECT_EQ(target, 142u);
        return Status::OK();
      },
      [&](auto& w) {
        phases.push_back("finish");
        EXPECT_TRUE(map.FinishShard(31, 2));
        windows.Release(w);
        return Status::OK();
      });
  ASSERT_TRUE(status.ok());
  EXPECT_EQ(phases,
            (std::vector<std::string>{"flush", "pin", "catchup", "finish"}));
  EXPECT_FALSE(Start(windows, map, 0, "e"));
  const auto floor = history.TakeoverFloor(31, recovered);
  ASSERT_EQ(floor, 97u);
  auto next = map.BuildAfterNodeRemoval(31, map.generation, floor);
  ReshardWindows::Window takeover;
  ASSERT_TRUE(windows.Register(map, map, next, 0, 1, &takeover).ok());
  takeover->map.BuildHandoffSources(map.entries, 0, 1, 31);
  map.ApplyWindow(takeover->map, takeover->removed);
  EXPECT_TRUE(map.HasValidRanges());
  EXPECT_TRUE(map.WaitForDeadNode(wait).has_value());
  for (const auto& e : map.entries) {
    for (const auto& source : e.handoff_sources)
      EXPECT_NE(source.source_node_id, 31u);
  }
  for (auto k : {"f", "i"}) {
    EXPECT_EQ(FindRangeOwner(map.entries, k)->physical_node_id, 19u);
    std::string value;
    ASSERT_TRUE(installed->Get(LookupKey(k, floor), &value, &status));
    EXPECT_EQ(value, k[0] == 'f' ? "B" : "A");
  }
}

TEST(ReshardWindow, ReconcileDelayedResponsesAndTlsIsolation) {
  ReshardWindows windows;
  auto map = Base();
  auto a = Start(windows, map, 0, "e");
  auto b = Start(windows, map, 2, "n");
  ASSERT_TRUE(a && b);
  map.ApplyWindow(a->map, {});
  map.routing_commit_version = 4;
  auto delayed = map;
  delayed.ApplyWindow(b->map, {});
  delayed.routing_commit_version = 5;
  RoutingCache cache, other;
  cache.Store(std::make_shared<ActiveRangeMap>(map));
  other.Store(std::make_shared<ActiveRangeMap>(Base()));
  auto before = cache.Load();
  std::thread finish([&] {
    auto updated = std::make_shared<ActiveRangeMap>(*cache.Load());
    EXPECT_FALSE(updated->FinishShard(19, 1));
    EXPECT_TRUE(updated->FinishShard(19, 2));
    cache.Store(updated);
  });
  finish.join();
  EXPECT_NE(before, cache.Load());
  auto current = *cache.Load();
  ASSERT_TRUE(current.Reconcile(delayed.ToProto()));
  EXPECT_EQ(current.routing_commit_version, 5u);
  EXPECT_TRUE(current.entries[0].handoff_sources.empty());
  EXPECT_FALSE(current.entries[2].handoff_sources.empty());
  delayed.routing_commit_version = 3;
  ASSERT_TRUE(delayed.FinishShard(7, 2));
  EXPECT_TRUE(current.Reconcile(delayed.ToProto()));
  EXPECT_FALSE(current.Reconcile(delayed.ToProto()));
  EXPECT_TRUE(current.entries[2].handoff_sources.empty());
  EXPECT_EQ(current.routing_commit_version, 5u);
  auto older = current.ToProto();
  ++current.membership_epoch;
  older.set_routing_commit_version(9);
  EXPECT_FALSE(current.Reconcile(older));
  EXPECT_EQ(current.routing_commit_version, 5u);
  cache.Store(std::make_shared<ActiveRangeMap>(current));
  other.Store(std::make_shared<ActiveRangeMap>(Base()));
  other.Store(std::make_shared<ActiveRangeMap>(Base()));
  EXPECT_EQ(FindRangeOwner(other.Load()->entries, "d")->physical_node_id, 31u);
  EXPECT_EQ(FindRangeOwner(cache.Load()->entries, "d")->physical_node_id, 19u);
}

TEST(ReshardWindow, MemoryBoundaryAndFixedRetryWatermark) {
  ReshardWindowTestPeer::CheckBoundary();
  ReshardWindows windows;
  auto w = Start(windows, Base(), 0, "e");
  ASSERT_TRUE(w);
  int flushes = 0;
  uint64_t completed = 42;
  for (int attempt = 0; attempt < 2; ++attempt) {
    auto status = ReshardWindows::Settle(
        {w}, {}, std::nullopt,
        [&](auto&) {
          ++flushes;
          return Status::OK();
        },
        [&] { return completed; },
        [&](const auto&, uint64_t target) {
          EXPECT_EQ(target, 42u);
          completed += 100;
          return attempt ? Status::OK()
                         : Status::UnavailableView("delayed ACK");
        },
        [](auto& window) {
          EXPECT_EQ(window.target, 42u);
          return Status::OK();
        });
    EXPECT_EQ(status.ok(), attempt == 1);
  }
  EXPECT_EQ(flushes, 1);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
