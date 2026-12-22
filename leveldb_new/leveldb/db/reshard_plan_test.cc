#include "db/db_impl.h"
#include "db/shard_ranges.h"
#include "gtest/gtest.h"

namespace leveldb::reshard {
namespace {
std::string Key(size_t i) { return std::to_string(1000000 + i); }

ActiveRangeMap Map(size_t n) {
  ActiveRangeMap m;
  m.membership_epoch = 8;
  for (size_t i = 0; i < n; ++i) {
    m.entries.push_back({int(i), uint32_t(7 + 3 * i), i ? Key(i * 1000) : "",
                         i + 1 == n ? "" : Key((i + 1) * 1000), 3, 7});
  }
  return m;
}

Batch Data(size_t node, size_t count, uint64_t delay, bool write = true) {
  Batch batch;
  for (size_t i = 0; i < count; ++i) {
    batch.push_back(
        {Key(1000 * node + i), write, delay, uint32_t(7 + 3 * node), 3});
  }
  return batch;
}

using Ids = std::vector<size_t>;
using Keys = std::vector<std::string>;

void Complete(ActiveRangeMap& map, DagPlan& dag, DagScheduler& scheduler,
              size_t id) {
  const auto& task = dag.tasks.at(id);
  ASSERT_TRUE(dag.Matches(map, task));
  auto next = map;
  DagPlan::ApplyTask(task, next.entries);
  ASSERT_TRUE(ValidatePlan(map, map, next, task.first, task.last));
  ASSERT_TRUE(next.HasValidRanges());
  for (size_t i = task.first; i < task.last; ++i) ++next.entries[i].shard_epoch;
  map = std::move(next);
  scheduler.OnFinished(id, true);
  dag.OnCompleted(id);
}

void RunDag(ActiveRangeMap& map, DagPlan& dag) {
  ASSERT_FALSE(dag.tasks.empty());
  DagScheduler scheduler(dag);
  size_t completed = 0;
  while (scheduler.Active()) {
    const auto ready = scheduler.NextReady();
    ASSERT_FALSE(ready.empty());
    for (size_t id : ready)
      ASSERT_NO_FATAL_FAILURE(Complete(map, dag, scheduler, id));
    completed += ready.size();
  }
  EXPECT_EQ(completed, dag.tasks.size());
}

Ids Loads(const ActiveRangeMap& map, const Pools& pools, bool delay = false) {
  Ids result(map.entries.size());
  for (const auto& batch : pools) {
    for (const auto& s : batch) {
      const auto* e = FindRangeOwner(map.entries, s.key);
      result.at(e - map.entries.data()) += delay ? s.delay : 1;
    }
  }
  return result;
}

TEST(ReshardPlan, MiddleWindowFeedsTwoParallelSuccessors) {
  auto map = Map(7);
  Pools pools;
  for (size_t count : {5, 10, 5, 90, 10, 10, 10})
    pools.push_back(Data(pools.size(), count, 1));
  auto dag = Planner().Build(map, pools, 3, 1.5, 1);
  ASSERT_EQ(dag.tasks.size(), 3u);
  EXPECT_EQ(dag.tasks[0].deps, Ids{1});
  EXPECT_EQ(dag.tasks[2].deps, Ids{1});
  DagScheduler scheduler(dag);
  ASSERT_EQ(scheduler.NextReady(), Ids{1});
  EXPECT_EQ(scheduler.PendingIdleSlots(), (std::set<size_t>{0, 1, 5, 6}));
  EXPECT_TRUE(scheduler.NextReady().empty());
  Complete(map, dag, scheduler, 1);
  EXPECT_EQ(Loads(map, pools), (Ids{5, 10, 45, 20, 40, 10, 10}));
  ASSERT_EQ(scheduler.NextReady(), (Ids{0, 2}));
  EXPECT_TRUE(scheduler.PendingIdleSlots().empty());
  Complete(map, dag, scheduler, 2);
  Complete(map, dag, scheduler, 0);
  EXPECT_EQ(Loads(map, pools), Ids(7, 20));
  EXPECT_FALSE(scheduler.Active());
}

TEST(ReshardPlan, RequiresStrictPeakImprovementForIndivisibleKeys) {
  auto map = Map(3);
  Pools pools{Data(0, 200, 1), Data(1, 650, 1), Data(2, 650, 1)};
  for (size_t i = 0; i < 3; ++i) {
    for (auto& s : pools[i]) s.key = Key(i * 1000);
  }
  for (size_t i = 250; i < 650; ++i) pools[2][i].key = Key(2001);
  EXPECT_TRUE(Planner().Build(map, pools, 3, 1.5, 1).tasks.empty());
  const std::vector<Bucket> buckets{
      {"A", 200}, {"B", 650}, {"C", 250}, {"D", 400}};
  EXPECT_EQ(ComputeMinMaxCuts(buckets, 3, 1500, 651), (Keys{"B", "C"}));
}

TEST(ReshardPlan, FullResolutionCutsForNineSlowReadsAnd1491Writes) {
  auto map = Map(3);
  Pools pools{Data(0, 900, 1), Data(1, 500, 1), Data(2, 100, 1)};
  for (size_t i = 0; i < 9; ++i) {
    pools[0][i].delay = 497;
    pools[0][i].write = false;
  }
  auto dag = Planner().Build(map, pools, 3, 1.5, 1);
  ASSERT_EQ(dag.tasks.size(), 1u);
  EXPECT_EQ(dag.tasks[0].cuts, (Keys{Key(4), Key(8)}));
  RunDag(map, dag);
  EXPECT_EQ(Loads(map, pools, true), Ids(3, 1988));
}

TEST(ReshardPlan, RequestBranchUsesSameWeightsForPrefixAndCuts) {
  auto map = Map(3);
  Pools pools{Data(0, 900, 1), Data(1, 500, 1), Data(2, 100, 8)};
  auto dag = Planner().Build(map, pools, 2, 1.5, 1);
  ASSERT_EQ(dag.tasks.size(), 2u);
  EXPECT_EQ(dag.tasks[1].deps, Ids{0});
  EXPECT_EQ(dag.tasks[0].cuts, Keys{Key(500)});
  EXPECT_EQ(dag.tasks[1].cuts, Keys{Key(1100)});
  RunDag(map, dag);
  EXPECT_EQ(Loads(map, pools), Ids(3, 500));
}

TEST(ReshardPlan, UniqueNonemptyKeysAndEarliestTie) {
  auto map = Map(3);
  Pools pools{Data(0, 60, 1), {}, {}};
  for (size_t i = 0; i < 60; ++i) pools[0][i].key = Key(i % 2);
  pools[0].push_back({"", true, 1, 7, 3});
  EXPECT_TRUE(Planner().Build(map, pools, 3, 1.5, 1).tasks.empty());
  for (size_t u : {3, 4}) {
    for (size_t i = 0; i < 60; ++i) pools[0][i].key = Key(i % u);
    auto dag = Planner().Build(map, pools, 8, 1.5, 1);
    ASSERT_EQ(dag.tasks.size(), 1u);
    EXPECT_EQ(dag.tasks[0].cuts, (Keys{Key(1), Key(2)}));
    auto live = map;
    RunDag(live, dag);
  }
  EXPECT_EQ(ComputeMinMaxCuts({{"a", 2}, {"b", 1}, {"c", 2}}, 2, 5, 5),
            Keys{"b"});
  EXPECT_EQ(
      ComputeMinMaxCuts({{"a", 2}, {"b", 1}, {"c", 3}, {"d", 3}}, 3, 9, 9),
      (Keys{"c", "d"}));
}

TEST(ReshardPlan, NormalizedReadWriteFallbackAndDuplicateRuns) {
  auto map = Map(2);
  Pools pools{Data(0, 100, 4, false), {}};
  auto check = [&](size_t cut) {
    auto dag = Planner().Build(map, pools, 2, 1.5, 1);
    ASSERT_EQ(dag.tasks.size(), 1u);
    EXPECT_EQ(dag.tasks[0].cuts, Keys{Key(cut)});
    auto live = map;
    RunDag(live, dag);
  };
  check(50);
  for (auto& s : pools[0]) s.write = true;
  check(50);
  for (int i = 0; i < 50; ++i) {
    pools[0][i].write = false;
    pools[0][i].delay = 16;
  }
  check(31);
  for (auto& s : pools[0])
    if (!s.write) s.delay = 0;
  check(50);
  for (auto& s : pools[0]) s.delay = 0;
  check(50);
  for (int i = 40; i < 57; ++i) pools[0][i].key = Key(40);
  check(57);
  for (size_t i = 1; i < pools[0].size(); ++i) pools[0][i].key = Key(1);
  check(1);
}

TEST(ReshardPlan, ForcedEqualityOverridesZeroAndOppositeExcess) {
  for (bool forward : {true, false}) {
    for (int delta : {0, 10}) {
      auto map = Map(3);
      const Keys cuts =
          forward ? Keys{Key(500), Key(1000)} : Keys{Key(2000), Key(2500)};
      const Weight left = forward ? 100 - delta : 100 + delta;
      auto dag = BuildDag(map, {left, 100, 200 - left}, 300, cuts, 2);
      ASSERT_EQ(dag.tasks.size(), 2u);
      EXPECT_EQ(dag.tasks[forward ? 1 : 0].deps, Ids{forward ? 0u : 1u});
      RunDag(map, dag);
    }
  }
}

TEST(ReshardPlan, SignedDeficitOrdersRightBeforeLeft) {
  auto map = Map(3);
  Pools pools{Data(0, 50, 1), Data(1, 80, 1), Data(2, 170, 1)};
  auto dag = Planner().Build(map, pools, 2, 1.5, 1);
  ASSERT_EQ(dag.tasks.size(), 2u);
  EXPECT_EQ(dag.tasks[0].deps, Ids{1});
  RunDag(map, dag);
  EXPECT_EQ(Loads(map, pools), Ids(3, 100));
}

TEST(ReshardPlan, PrunesConsecutiveWindowsAndKeepsShortTail) {
  auto map = Map(8);
  const std::vector<Weight> loads{100, 1, 1, 1, 1, 1, 1, 1};
  Keys cuts;
  for (size_t i = 1; i < 8; ++i) cuts.push_back(Key(i * 1000));
  EXPECT_TRUE(BuildDag(map, loads, 107, cuts, 3).tasks.empty());
  cuts.front() = Key(585);
  cuts.back() = Key(6900);
  auto dag = BuildDag(map, loads, 107, cuts, 3);
  ASSERT_EQ(dag.tasks.size(), 2u);
  EXPECT_EQ(dag.tasks[1].first, 6u);
  EXPECT_EQ(dag.tasks[1].last, 8u);
  DagScheduler scheduler(dag);
  ASSERT_EQ(scheduler.NextReady(), (Ids{0, 1}));
  Complete(map, dag, scheduler, 0);
  Complete(map, dag, scheduler, 1);
  EXPECT_FALSE(scheduler.Active());
}

TEST(ReshardPlan, GlobalThresholdBoundaries) {
  for (auto [n, threshold] :
       std::vector<std::pair<size_t, size_t>>{{29, 1500},
                                              {30, 1500},
                                              {31, 1550},
                                              {99, 4950},
                                              {100, 5000},
                                              {101, 5000}}) {
    const auto map = Map(n);
    Accumulator acc;
    Pools round;
    const auto hot = Data(0, 1, 1).front();
    ASSERT_FALSE(acc.Add(map, Data(n - 1, 1, 1).front(), round));
    for (size_t i = 1; i < threshold - 1; ++i)
      ASSERT_FALSE(acc.Add(map, hot, round));
    ASSERT_TRUE(acc.Add(map, hot, round));
    ASSERT_EQ(round.size(), n);
    EXPECT_EQ(round.back().size(), 1u);
    EXPECT_EQ(round.front().size(), threshold - 1);
    EXPECT_EQ(acc.total, 0u);
  }
}

TEST(ReshardPlan, PublishFencesEpochAndBootAndPreservesOtherOwners) {
  auto map = Map(3);
  Accumulator acc;
  Pools round;
  for (size_t i = 0; i < 3; ++i) acc.Add(map, Data(i, 1, 1).front(), round);
  auto next = map;
  ++next.entries[0].shard_epoch;
  ++next.entries[1].boot_inc;
  acc.Publish(&map, next);
  EXPECT_FALSE(acc.Add(next, Data(0, 1, 1).front(), round));
  EXPECT_TRUE(acc.pools[0].empty());
  EXPECT_TRUE(acc.pools[1].empty());
  EXPECT_EQ(acc.pools[2].size(), 1u);
  EXPECT_EQ(acc.total, 1u);
}

TEST(ReshardPlan, CapByOwnerAndOperation) {
  for (size_t n : {19, 20, 21}) {
    auto batch = Data(0, n, 100, false);
    batch.back().delay = UINT64_MAX;
    auto writes = Data(0, 19, 1);
    writes.back().delay = 5000;
    batch.insert(batch.end(), writes.begin(), writes.end());
    const uint64_t capped = n == 19 ? UINT64_MAX : 100;
    EXPECT_EQ(Cap(batch), Weight(capped) + (n - 1) * 100 + 5018);
    EXPECT_EQ(batch[n - 1].delay, capped);
    EXPECT_EQ(batch.back().delay, 5000u);
  }
}

TEST(ReshardPlan, OnlyEligibleNodesCanBeHotAndZeroDelayUsesCounts) {
  auto map = Map(4);
  Pools pools{Data(0, 19, 200), {}, {}, {}};
  EXPECT_TRUE(Planner().Build(map, pools, 3, 1.5, 1).tasks.empty());
  pools = {Data(0, 100, 10), Data(1, 20, 1), Data(2, 20, 1), Data(3, 1, 1100)};
  EXPECT_FALSE(Planner().Build(map, pools, 3, 1.5, 1).tasks.empty());
  EXPECT_TRUE(Planner().Build(map, pools, 1, 1.5, 1).tasks.empty());
  EXPECT_TRUE(
      Planner().Build(Map(1), {Data(0, 20, 1)}, 3, 1.5, 1).tasks.empty());
  pools = {Data(0, 20, 0), Data(1, 20, 0), Data(2, 20, 0), Data(3, 20, 0)};
  EXPECT_TRUE(Planner().Build(map, pools, 3, 1.5, 1).tasks.empty());
  pools[0] = Data(0, 60, 0);
  auto dag = Planner().Build(map, pools, 3, 1.5, 1);
  RunDag(map, dag);
  EXPECT_EQ(Loads(map, pools), Ids(4, 30));
}

TEST(ReshardPlan,
     DelayConfirmationTracksHotOwnerDirectionAndConsecutiveRounds) {
  auto map = Map(3);
  Planner planner;
  auto attempt = [&](uint64_t round, uint64_t a, uint64_t b, uint64_t c) {
    Pools pools{Data(0, 60, a), Data(1, 60, b), Data(2, 60, c)};
    return planner.Build(map, pools, 3, 1.5, round);
  };
  EXPECT_TRUE(attempt(1, 3, 1, 1).tasks.empty());
  EXPECT_TRUE(attempt(2, 1, 1, 3).tasks.empty());
  auto dag = attempt(3, 1, 1, 3);
  ASSERT_EQ(dag.tasks.size(), 1u);
  EXPECT_EQ(dag.tasks[0].cuts, (Keys{Key(1040), Key(2027)}));
  EXPECT_TRUE(attempt(4, 1, 4, 2).tasks.empty());
  EXPECT_TRUE(attempt(5, 2, 4, 1).tasks.empty());
  EXPECT_FALSE(attempt(6, 2, 4, 1).tasks.empty());
  ++map.entries[0].shard_epoch;
  EXPECT_TRUE(attempt(7, 2, 4, 1).tasks.empty());
  ++map.membership_epoch;
  EXPECT_TRUE(attempt(8, 2, 4, 1).tasks.empty());
  ++map.entries[2].boot_inc;
  EXPECT_TRUE(attempt(9, 2, 4, 1).tasks.empty());
  EXPECT_TRUE(attempt(11, 2, 4, 1).tasks.empty());
  planner.ResetStreak();
  EXPECT_TRUE(attempt(12, 2, 4, 1).tasks.empty());
  EXPECT_TRUE(attempt(13, 1, 1, 1).tasks.empty());
  EXPECT_TRUE(attempt(14, 2, 4, 1).tasks.empty());
  EXPECT_FALSE(
      planner.Build(map, {Data(0, 80, 1), {}, {}}, 3, 1.5, 15).tasks.empty());
  EXPECT_TRUE(attempt(16, 2, 4, 1).tasks.empty());
}

TEST(ReshardPlan, RequestSkewWinsAcrossGlobalAndLocalTriggers) {
  auto map = Map(4);
  Pools pools{Data(0, 50, 10), Data(1, 50, 4), Data(2, 90, 4), Data(3, 10, 1)};
  auto dag = Planner().Build(map, pools, 4, 1.5, 1);
  RunDag(map, dag);
  EXPECT_EQ(Loads(map, pools), Ids(4, 50));
}

TEST(ReshardPlan, NoncontiguousPhysicalIdsAndUniformDelayScaling) {
  auto map = Map(100);
  Pools pools(100);
  for (size_t i = 0; i < 100; ++i)
    pools[i] = Data(i, i == 30 ? 400 : 40, 10, i % 2);
  auto dag = Planner().Build(map, pools, 3, 1.5, 1);
  for (auto& batch : pools)
    for (auto& s : batch) s.delay *= 100;
  auto scaled = Planner().Build(map, pools, 3, 1.5, 1);
  ASSERT_EQ(dag.tasks.size(), 50u);
  ASSERT_EQ(scaled.tasks.size(), dag.tasks.size());
  for (size_t i = 0; i < dag.tasks.size(); ++i) {
    const auto& task = dag.tasks[i];
    EXPECT_EQ(task.first, 2 * i);
    EXPECT_EQ(task.last, std::min<size_t>(100, 2 * i + 3));
    EXPECT_EQ(task.cuts, scaled.tasks[i].cuts);
    EXPECT_EQ(task.deps, scaled.tasks[i].deps);
  }
  RunDag(map, dag);
  const auto loads = Loads(map, pools);
  EXPECT_EQ(*std::max_element(loads.begin(), loads.end()), 44u);
}

TEST(ReshardPlan, RejectsRouteDriftButAcceptsCompletedSharedEndpoint) {
  auto map = Map(3);
  auto dag = BuildDag(map, {150, 80, 70}, 300, {Key(100), Key(1050)}, 2);
  ASSERT_EQ(dag.tasks.size(), 2u);
  DagScheduler scheduler(dag);
  ASSERT_EQ(scheduler.NextReady(), Ids{0});
  const auto initial = map;
  Complete(map, dag, scheduler, 0);
  const auto& next = dag.tasks[1];
  EXPECT_TRUE(dag.Matches(map, next));
  EXPECT_FALSE(dag.Matches(initial, next));
  auto live = map;
  ++live.entries[2].shard_epoch;
  EXPECT_FALSE(dag.Matches(live, next));
  live = map;
  ++live.entries[1].boot_inc;
  EXPECT_FALSE(dag.Matches(live, next));
  live = map;
  ++live.membership_epoch;
  EXPECT_FALSE(dag.Matches(live, next));
  live = map;
  std::swap(live.entries[0], live.entries[1]);
  EXPECT_FALSE(dag.Matches(live, next));
  ASSERT_EQ(scheduler.NextReady(), Ids{1});
  Complete(map, dag, scheduler, 1);
}

TEST(ReshardPlan, ZeroExcessWindowsAreMutuallyExclusiveWithinEachBatch) {
  auto map = Map(4);
  auto dag = BuildDag(map, {100, 100, 100, 100}, 400,
                      {Key(900), Key(1900), Key(2900)}, 2);
  for (const auto& task : dag.tasks) EXPECT_TRUE(task.deps.empty());
  DagScheduler scheduler(dag);
  ASSERT_EQ(scheduler.NextReady(), (Ids{0, 2}));
  EXPECT_TRUE(scheduler.NextReady().empty());
  Complete(map, dag, scheduler, 2);
  EXPECT_TRUE(scheduler.NextReady().empty());
  Complete(map, dag, scheduler, 0);
  ASSERT_EQ(scheduler.NextReady(), Ids{1});
  Complete(map, dag, scheduler, 1);
  EXPECT_FALSE(scheduler.Active());
  EXPECT_FALSE(scheduler.Aborted());
}

TEST(ReshardPlan, AbortCancelsPendingAndDrainsEveryRunningTask) {
  auto dag = BuildDag(Map(4), {100, 100, 100, 100}, 400,
                      {Key(900), Key(1900), Key(2900)}, 2);
  for (bool stopping : {false, true}) {
    DagScheduler scheduler(dag);
    ASSERT_EQ(scheduler.NextReady(), (Ids{0, 2}));
    if (stopping) scheduler.AbortPending();
    scheduler.OnFinished(2, stopping);
    EXPECT_TRUE(scheduler.Aborted());
    EXPECT_TRUE(scheduler.Active());
    EXPECT_TRUE(scheduler.NextReady().empty());
    scheduler.OnFinished(0, true);
    EXPECT_FALSE(scheduler.Active());
  }
}

TEST(ReshardPlan, ValidateEveryParticipantAndBoundary) {
  auto base = Map(5);
  auto plan = base;
  auto& e = plan.entries;
  e[1].max_user_key_not_include = e[2].min_user_key_include = Key(1500);
  EXPECT_TRUE(ValidatePlan(base, base, plan, 1, 4));
  EXPECT_FALSE(ValidatePlan(base, base, base, 1, 4));
  for (int i = 1; i < 4; ++i) {
    auto live = base;
    ++live.entries[i].boot_inc;
    EXPECT_FALSE(ValidatePlan(live, base, plan, 1, 4));
    live = base;
    ++live.entries[i].shard_epoch;
    EXPECT_FALSE(ValidatePlan(live, base, plan, 1, 4));
    live = base;
    ++live.entries[i].physical_node_id;
    EXPECT_FALSE(ValidatePlan(live, base, plan, 1, 4));
  }
  auto live = base;
  ++live.membership_epoch;
  EXPECT_FALSE(ValidatePlan(live, base, plan, 1, 4));
  live = base;
  std::swap(live.entries[2], live.entries[3]);
  EXPECT_FALSE(ValidatePlan(live, base, plan, 1, 4));
  auto invalid = plan;
  invalid.entries[1].min_user_key_include = "";
  EXPECT_FALSE(ValidatePlan(base, base, invalid, 1, 4));
  invalid = plan;
  invalid.entries[3].max_user_key_not_include = "";
  EXPECT_FALSE(ValidatePlan(base, base, invalid, 1, 4));
  e[2].min_user_key_include = Key(1501);
  EXPECT_FALSE(ValidatePlan(base, base, plan, 1, 4));
  for (int cut : {3000, 3001}) {
    e[1].max_user_key_not_include = e[2].min_user_key_include = Key(cut);
    EXPECT_FALSE(ValidatePlan(base, base, plan, 1, 4));
  }
}

TEST(ReshardPlan, SenderFullPeriodicExitAndClose) {
  std::mutex mu;
  std::condition_variable ready;
  std::vector<size_t> sizes;
  Sender sender;
  sender.Start([&](Batch batch) {
    std::lock_guard lock(mu);
    sizes.push_back(batch.size());
    ready.notify_one();
  });
  auto wait = [&](size_t n) {
    std::unique_lock lock(mu);
    return ready.wait_for(lock, std::chrono::seconds(3),
                          [&] { return sizes.size() >= n; });
  };
  for (auto& s : Data(0, 32, 1)) sender.Add(s);
  ASSERT_TRUE(wait(1));
  sender.Add({"periodic", false, 1, 7, 3});
  ASSERT_TRUE(wait(2));
  std::thread([&] { sender.Add({"exit", false, 1, 7, 3}); }).join();
  ASSERT_TRUE(wait(3));
  sender.Add({"close", false, 1, 7, 3});
  sender.Stop();
  EXPECT_EQ(sizes, (std::vector<size_t>{32, 1, 1, 1}));
}
}  // namespace
}  // namespace leveldb::reshard

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
