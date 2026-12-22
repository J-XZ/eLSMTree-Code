#include "db/db_impl_internal.h"
#include "db/mem_replica_gc.h"
#include "db/replica_placement.h"

#include <algorithm>
#include <barrier>
#include <string>
#include <thread>
#include <vector>

#include "gtest/gtest.h"

namespace leveldb {

DBImpl::DBImpl(const Options& options)
    : closed_(true),
      env_(nullptr),
      env_posix_(nullptr),
      internal_filter_policy_(nullptr),
      owns_info_log_(false),
      owns_cache_(false),
      table_cache_(nullptr),
      internal_comparator_(options.comparator),
      max_imm_tables_(kDefaultMaxImmTables),
      memtable_prealloc_watermark_pct_(kDefaultMemtablePreallocWatermarkPct),
      shutting_down_(false),
      background_work_finished_signal_(&mutex_),
      storage_failover_cv_(&mutex_),
      writer_attempt_cv_(&mutex_),
      versions_(nullptr),
      rpc_objects_(1),
      thread_pool(0, nullptr, "subCom1"),
      sub_compaction_parallel_worker(0, nullptr, "subCom2"),
      spdk_env_(nullptr) {}

struct ReplicaMemRecoveryTestPeer {
  static void ConcurrentCompletions() {
    DBImpl db(Options{});
    auto binding = std::make_shared<DBImpl::ReplicaMemBinding>();
    binding->config_epoch = db.replica_config_epoch_.load();
    binding->targets.resize(2);
    constexpr int rounds = 4096;
    std::barrier phase(3);
    DBImpl::ReplicaFlight* flight = nullptr;
    auto complete = [&] {
      for (int i = 0; i < rounds; ++i) {
        phase.arrive_and_wait();
        DBImpl::OnReplicaFlightDone(flight);
        phase.arrive_and_wait();
      }
    };
    std::thread first(complete);
    std::thread second(complete);
    for (int i = 0; i < rounds; ++i) {
      binding->pending_batches = 3;
      db.replica_inflight_ = 4;
      db.replica_inflight_bytes_ = 2 * (17 + 5);
      flight = new DBImpl::ReplicaFlight();
      flight->db = &db;
      flight->binding = binding;
      flight->batch_count = 2;
      flight->remaining = 2;
      flight->rpc_fanout = 2;
      flight->inflight_bytes = 2 * 17;
      phase.arrive_and_wait();
      db.FireReplicaFlight({"batch"}, 7, 0, binding, 2 * 5);
      phase.arrive_and_wait();
      EXPECT_EQ(db.replica_inflight_, 0);
      EXPECT_EQ(db.replica_inflight_bytes_, 0u);
      EXPECT_EQ(binding->pending_batches, 0u);
    }
    first.join();
    second.join();
  }
};

TEST(ReplicaFlight, ConcurrentCompletionsReleaseEachReservationOnce) {
  ReplicaMemRecoveryTestPeer::ConcurrentCompletions();
}

namespace {
struct Payload {
  std::vector<std::string> data;
};
using Groups = ReplicatedMemGroups<Payload>;

void Append(Groups* g, uint64_t seq, const std::string& v) {
  static uint64_t batch_id = 100;
  Payload* p = g->GroupForAppend(1, seq, batch_id++);
  ASSERT_NE(p, nullptr);
  p->data.push_back(v);
}
}  // namespace

TEST(ReplicatedMemGroups, GroupsBatchesByMemSeq) {
  Groups g;
  Append(&g, 7, "a");
  Append(&g, 7, "b");
  Append(&g, 8, "c");
  ASSERT_EQ(g.size(), 2u);
  ASSERT_EQ(g.GroupForAppend(1, 7, 1)->data.size(), 2u);
  ASSERT_EQ(g.GroupForAppend(1, 8, 1)->data.size(), 1u);
}

TEST(ReplicatedMemGroups, OutOfOrderArrivalKeepsGroupsSeparate) {
  Groups g;
  Append(&g, 9, "later");
  Append(&g, 7, "earlier");
  Append(&g, 8, "middle");
  ASSERT_EQ(g.size(), 3u);
  ASSERT_EQ(g.GroupForAppend(1, 7, 1)->data[0], "earlier");
  ASSERT_EQ(g.GroupForAppend(1, 9, 1)->data[0], "later");
}

TEST(ReplicatedMemGroups, RetireKeepsAnEarlierUnflushedGroup) {
  Groups g;
  Append(&g, 7, "a");
  Append(&g, 8, "b");
  Append(&g, 9, "c");

  g.Retire(1, 8);
  ASSERT_EQ(g.size(), 2u);
  ASSERT_EQ(g.GroupForAppend(1, 7, 1)->data.front(), "a");
  ASSERT_EQ(g.GroupForAppend(1, 8, 1), nullptr);
}

TEST(ReplicatedMemGroups, RetireWithoutAnyReplicatedDataIsHarmless) {
  Groups g;
  Append(&g, 9, "c");
  g.Retire(1, 8);
  ASSERT_EQ(g.size(), 1u);
}

TEST(ReplicatedMemGroups, LateBatchForRetiredMemtableIsDropped) {
  Groups g;
  Append(&g, 7, "a");
  g.Retire(1, 7);

  ASSERT_EQ(g.GroupForAppend(1, 7, 1), nullptr);
  ASSERT_EQ(g.size(), 0u);
  Append(&g, 6, "late unflushed batch");
}

TEST(ReplicatedMemGroups, NewerMemtableStillAcceptedAfterRetire) {
  Groups g;
  g.Retire(1, 7);
  Append(&g, 8, "next");
  ASSERT_EQ(g.size(), 1u);
}

TEST(ReplicatedMemGroups, ForEachPendingSkipsRetiredGroups) {
  Groups g;
  Append(&g, 7, "a");
  Append(&g, 8, "b");
  Append(&g, 9, "c");
  g.Retire(1, 8);
  std::vector<uint64_t> seen;
  g.ForEachPending(
      [&](uint64_t, uint64_t seq, const Payload&) { seen.push_back(seq); });
  std::sort(seen.begin(), seen.end());
  EXPECT_EQ(seen, (std::vector<uint64_t>{7, 9}));
}

TEST(ReplicaPlacement, MemTableReceiverDistribution) {
  const int expected[3][2] = {{1, 2}, {2, 0}, {0, 1}};
  for (int source = 0; source < 3; ++source) {
    EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(source, 1, 3),
              expected[source][0]);
    EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(source, 2, 3),
              expected[source][1]);
  }
  EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(0, 0, 3), 1);
  EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(0, 1, 2), 1);
  EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(0, 2, 2), 1);
  EXPECT_EQ(ReplicaPlacement::MemTableReceiverIndex(0, 1, 1), -1);
}

TEST(ReplicaPlacement, SstExecutorDistribution) {
  for (uint64_t file = 0; file < 6; ++file) {
    for (int slot = 1; slot <= 2; ++slot) {
      EXPECT_EQ(ReplicaPlacement::SstExecutorIndex(file, slot, 3),
                static_cast<int>((file + slot - 1) % 3));
    }
  }
  EXPECT_EQ(ReplicaPlacement::SstExecutorIndex(1, 0, 3), 0);
  EXPECT_EQ(ReplicaPlacement::SstExecutorIndex(1, -1, 3), -1);
  EXPECT_EQ(ReplicaPlacement::SstExecutorIndex(1, 1, 0), -1);
}

TEST(ReplicatedMemGroups, BatchIdsAreIdempotentAndEpochBound) {
  Groups g;
  bool duplicate = false;
  ASSERT_NE(g.GroupForAppend(4, 7, 11, &duplicate), nullptr);
  EXPECT_FALSE(duplicate);
  EXPECT_EQ(g.GroupForAppend(4, 7, 11, &duplicate), nullptr);
  EXPECT_TRUE(duplicate);
  ASSERT_NE(g.GroupForAppend(5, 7, 11, &duplicate), nullptr);
  EXPECT_FALSE(duplicate);
  g.Retire(4, 7);
  EXPECT_EQ(g.GroupForAppend(4, 7, 12, &duplicate), nullptr);
  EXPECT_NE(g.GroupForAppend(5, 7, 12, &duplicate), nullptr);
  g.Retire(0, 7);
  EXPECT_NE(g.GroupForAppend(5, 7, 13, &duplicate), nullptr);
  EXPECT_EQ(g.GroupForAppend(0, 7, 13, &duplicate), nullptr);
}

TEST(ReplicatedMemGroups, OutOfOrderRetireClosesOnlyCoveredGaps) {
  Groups g;
  g.Retire(1, 9);
  g.Retire(1, 7);
  Append(&g, 8, "still needed");
  g.Retire(1, 8);
  g.Retire(1, 8);
  for (auto seq : {7, 8, 9}) EXPECT_EQ(g.GroupForAppend(1, seq, 1), nullptr);
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
