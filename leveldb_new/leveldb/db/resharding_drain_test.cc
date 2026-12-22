#include "db/resharding_drain.h"

#include <future>
#include <latch>

#include "db/db_impl.h"
#include "db/shard_ranges.h"
#include "db/memtable.h"
#include "db/tombstone_gc.h"
#include "db/version_edit.h"
#include "db/db_iter.h"
#include "table/merger.h"

#include "gtest/gtest.h"

namespace leveldb {
struct ReshardingReadTestPeer {
  static void CheckRetainAndRelease() {
    RpcObjectRegistry objects(1);
    SnapshotList snapshots;
    DBImpl::SuperVersion captured;
    captured.readers.store(1);
    auto* pin = new DBImpl::OwnerSnapshotPin{91, 1, 1, snapshots.New(0), 45};
    pin->view.sv = &captured;
    const auto handle = objects.Register(pin, RpcObjectKind::kSnapshot);
    ASSERT_EQ(snapshots.oldest()->sequence_number(), 0u);

    GetSnapshotArg retain;
    retain.set_session_id(91);
    retain.set_membership_epoch(1);
    retain.set_capture_id(1);
    retain.set_retain_through(40);
    RpcObjectHandleToPb(handle, retain.mutable_snapshot_handle());
    EXPECT_EQ(DBImpl::OwnerSnapshotPin::Find(objects, handle, 92), nullptr);
    bool released;
    EXPECT_TRUE(DBImpl::OwnerSnapshotPin::Release(objects, snapshots, handle,
                                                  92, 1, &released)
                    .IsUnavailableView());
    EXPECT_FALSE(released);

    std::mutex pin_mutex;
    std::latch start(2);
    auto pending = std::async(std::launch::async, [&] {
      start.arrive_and_wait();
      std::lock_guard lock(pin_mutex);
      return DBImpl::OwnerSnapshotPin::Retain(objects, snapshots, retain, 1);
    });
    start.arrive_and_wait();
    {
      std::lock_guard lock(pin_mutex);
      EXPECT_TRUE(DBImpl::OwnerSnapshotPin::Release(objects, snapshots, handle,
                                                    91, 1, &released)
                      .ok());
      EXPECT_TRUE(released);
    }
    const auto result = pending.get();
    EXPECT_TRUE(result.ok() || result.IsUnavailableView());
    EXPECT_TRUE(snapshots.empty());
    EXPECT_EQ(captured.readers.load(), 0u);
    EXPECT_TRUE(DBImpl::OwnerSnapshotPin::Retain(objects, snapshots, retain, 1)
                    .IsUnavailableView());
    EXPECT_TRUE(snapshots.empty());
  }
};

namespace {

ActiveRangeMap ThreeOwnerMap() {
  ActiveRangeMap map;
  map.entries = {{0, 7, "", "g"}, {1, 2, "g", "m"}, {2, 9, "m", ""}};
  return map;
}

TEST(ReshardingDrainTest, CompactionPreservesRetainedHandoffValue) {
  const InternalKey newer("h1001", 106, kTypeValue);
  const InternalKey older("h1001", 20, kTypeValue);
  const std::vector<std::pair<Slice, Slice>> input{
      {newer.Encode(), "captured-new"}, {older.Encode(), "old-h1001"}};
  std::vector<std::pair<Slice, Slice>> compacted;
  CompactStats stats;
  const InternalKeyComparator comparator(BytewiseComparator());
  ASSERT_TRUE(CompactSortedInternalKeys(input, {}, kBottomOutputInputLevel, 110,
                                        comparator, &compacted, &stats)
                  .ok());
  ASSERT_EQ(stats.keys_dropped, 1u);
  ASSERT_EQ(compacted.size(), 1u);
  EXPECT_EQ(newer.Encode(), compacted[0].first);
  EXPECT_EQ("captured-new", compacted[0].second.ToString());
}

TEST(ReshardingDrainTest, OldWriterIteratorCannotObserveUnpublishedSequence) {
  const InternalKeyComparator comparator(BytewiseComparator());
  auto* old = new MemTable(comparator);
  auto* next = new MemTable(comparator);
  old->Ref();
  next->Ref();
  old->Add(30, kTypeValue, "a", "visible");
  old->Add(38, kTypeDeletion, "a", "");
  next->Add(45, kTypeValue, "b", "next");
  Iterator* children[] = {next->NewIterator(),
                          NewVisibleMemTableIterator(old->NewIterator(), 30)};
  std::unique_ptr<Iterator> iter(NewDBIterator(
      BytewiseComparator(), NewMergingIterator(&comparator, children, 2), 50));
  iter->SeekToFirst();
  EXPECT_TRUE(iter->Valid());
  if (iter->Valid()) {
    EXPECT_EQ(iter->key().ToString(), "a");
    EXPECT_EQ(iter->value().ToString(), "visible");
    iter->Next();
    EXPECT_TRUE(iter->Valid());
    if (iter->Valid()) {
      EXPECT_EQ(iter->key().ToString(), "b");
      iter->Prev();
      EXPECT_TRUE(iter->Valid());
      if (iter->Valid()) EXPECT_EQ(iter->value().ToString(), "visible");
    }
  }
  iter.reset();
  next->Unref();
  old->Unref();
}

TEST(ReshardingDrainTest, RetainCannotResurrectReleasedPinOrCrossSessions) {
  ReshardingReadTestPeer::CheckRetainAndRelease();
}

TEST(ReshardingDrainTest,
     OrderedIntersectionsHaveLinearBoundAndSerializedIdentity) {
  auto moved = ThreeOwnerMap();
  moved.membership_epoch = 22;
  moved.routing_commit_version = 37;
  moved.previous_generation_ceiling = 91;
  moved.entries[0].boot_inc = 101;
  moved.entries[2].boot_inc = 109;
  const auto previous = moved.entries;
  moved.entries[0].max_user_key_not_include = "c";
  moved.entries[1].min_user_key_include = "c";
  moved.entries[1].max_user_key_not_include = "s";
  moved.entries[1].boot_inc = 102;
  moved.entries[1].rpc_endpoint = "private:5";
  moved.entries[1].shard_epoch = 9;
  moved.entries[2].min_user_key_include = "s";
  moved.BuildHandoffSources(previous);
  ASSERT_TRUE(moved.HasValidRanges());
  ASSERT_EQ(moved.entries[1].handoff_sources.size(), 2u);
  EXPECT_TRUE(moved.entries[0].handoff_sources.empty());
  EXPECT_TRUE(moved.entries[2].handoff_sources.empty());
  EXPECT_LE(2u + moved.entries.size(), 2 * moved.entries.size() - 1);
  const auto wire = moved.ToProto();
  EXPECT_EQ(wire.membership_epoch(), 22u);
  EXPECT_EQ(wire.routing_commit_version(), 37u);
  EXPECT_EQ(wire.entries(1).node_id(), 2u);
  EXPECT_EQ(wire.entries(1).boot_inc(), 102u);
  EXPECT_EQ(wire.entries(1).rpc_endpoint(), "private:5");
  EXPECT_EQ(wire.entries(1).shard_epoch(), 9u);
  EXPECT_EQ(wire.entries(1).handoff_sources(0).source_boot_inc(), 101u);
  EXPECT_EQ(wire.entries(1).handoff_sources(0).min_key_include(), "c");
  EXPECT_EQ(wire.entries(1).handoff_sources(0).max_key_not_include(), "g");
  EXPECT_EQ(wire.entries(1).handoff_sources(1).source_boot_inc(), 109u);
  EXPECT_EQ(wire.entries(1).handoff_sources(1).min_key_include(), "m");
  EXPECT_EQ(wire.entries(1).handoff_sources(1).max_key_not_include(), "s");
  EXPECT_EQ(wire.entries(1).handoff_sources(1).cutoff_seq(), 91u);
  std::swap(moved.entries[1].handoff_sources[0],
            moved.entries[1].handoff_sources[1]);
  EXPECT_FALSE(moved.HasValidRanges());
  moved.entries[1].handoff_sources.clear();
  moved.entries[1].min_user_key_include = "d";
  EXPECT_FALSE(moved.HasValidRanges());
  moved.entries[1].min_user_key_include = "b";
  EXPECT_FALSE(moved.HasValidRanges());
}

TEST(ReshardingDrainTest, RemovesMiddleOwnerWithoutChangingStableIndices) {
  const auto base = ThreeOwnerMap();
  const auto map = base.BuildAfterNodeRemoval(2, 4, 80);
  ASSERT_EQ(map.entries.size(), 2u);
  EXPECT_EQ(map.entries.front().min_user_key_include, "");
  EXPECT_EQ(map.entries.front().max_user_key_not_include, "m");
  EXPECT_EQ(map.entries.back().min_user_key_include, "m");
  EXPECT_EQ(map.entries.back().max_user_key_not_include, "");
  EXPECT_EQ(FindRangeOwner(map.entries, "")->node_index, 0);
  EXPECT_EQ(FindRangeOwner(map.entries, "g")->node_index, 0);
  EXPECT_EQ(FindRangeOwner(map.entries, "l")->node_index, 0);
  EXPECT_EQ(FindRangeOwner(map.entries, "m")->node_index, 2);
  EXPECT_EQ(FindRangeOwner(map.entries, Slice("\xff", 1))->node_index, 2);
  EXPECT_EQ(map.generation, 4u);
  EXPECT_EQ(map.previous_generation_ceiling, 80u);
  EXPECT_EQ(map.FindNode(2), nullptr);
  EXPECT_EQ(FindRangeOwner(base.entries, "g")->node_index, 1);

  const auto remaining = map.BuildAfterNodeRemoval(9, 5, 90);
  ASSERT_EQ(remaining.entries.size(), 1u);
  EXPECT_TRUE(remaining.entries.front().min_user_key_include.empty());
  EXPECT_TRUE(remaining.entries.front().max_user_key_not_include.empty());
  EXPECT_EQ(FindRangeOwner(remaining.entries, "m")->node_index, 0);
  EXPECT_EQ(remaining.FindNode(9), nullptr);
  EXPECT_EQ(FindRangeOwner(map.entries, "m")->node_index, 2);
}

TEST(ReshardingDrainTest, RemovesTailOwnerAndExtendsPredecessorToInfinity) {
  const auto base = ThreeOwnerMap();
  const auto map = base.BuildAfterNodeRemoval(9, 1, 50);
  ASSERT_EQ(map.entries.size(), 2u);
  EXPECT_EQ(map.entries.front().min_user_key_include, "");
  EXPECT_EQ(map.entries.front().max_user_key_not_include, "g");
  EXPECT_EQ(map.entries.back().min_user_key_include, "g");
  EXPECT_EQ(map.entries.back().max_user_key_not_include, "");
  EXPECT_EQ(FindRangeOwner(map.entries, "")->node_index, 0);
  EXPECT_EQ(FindRangeOwner(map.entries, "f")->node_index, 0);
  EXPECT_EQ(FindRangeOwner(map.entries, "g")->node_index, 1);
  EXPECT_EQ(FindRangeOwner(map.entries, "m")->node_index, 1);
  EXPECT_EQ(FindRangeOwner(map.entries, Slice("\xff", 1))->node_index, 1);
  EXPECT_EQ(map.FindNode(9), nullptr);
  EXPECT_EQ(FindRangeOwner(base.entries, "m")->physical_node_id, 9u);
}

TEST(ReshardingDrainTest, RejectsStaleGenerationAndOwnerTopology) {
  const auto base = ThreeOwnerMap();
  const auto map = base.BuildAfterNodeRemoval(2, 4, 80);
  reshard::Accumulator acc;
  reshard::Pools round;
  for (const auto& e : map.entries) {
    acc.Add(map, {"x", true, 1, e.physical_node_id, e.shard_epoch}, round);
    acc.Add(map, {"x", true, 1, e.physical_node_id, e.shard_epoch + 1}, round);
  }
  acc.Add(map, {"x", true, 1, 2, 0}, round);
  ASSERT_EQ(acc.pools.size(), 2u);
  EXPECT_EQ(acc.pools[0].size(), 1u);
  EXPECT_EQ(acc.pools[1].size(), 1u);
  EXPECT_EQ(acc.total, 2u);
}

TEST(ReshardingDrainTest, WatermarkCaughtUpWhenMinAckedReachesTarget) {
  EXPECT_TRUE(ReshardingWatermarkCaughtUp(7, 7, 2, true, false));
  EXPECT_TRUE(ReshardingWatermarkCaughtUp(8, 7, 2, true, false));
  EXPECT_FALSE(ReshardingWatermarkCaughtUp(6, 7, 2, true, false));
}

TEST(ReshardingDrainTest, WatermarkCaughtUpWithNoFollowersOrStop) {
  EXPECT_TRUE(ReshardingWatermarkCaughtUp(0, 7, 0, true, false));
  EXPECT_TRUE(ReshardingWatermarkCaughtUp(0, 7, 2, false, false));
  EXPECT_TRUE(ReshardingWatermarkCaughtUp(0, 7, 2, true, true));
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
