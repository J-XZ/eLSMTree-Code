#include "db/compaction_schedule.h"

#include "db/version_set.h"
#include "gtest/gtest.h"
#include "util/mutexlock.h"
#include "util/testutil.h"

#include <algorithm>
#include <functional>
#include <memory>
#include <set>
#include <thread>
#include <vector>

namespace leveldb {
namespace {

TEST(CompactionDebtTest, L0BelowTriggerIsZero) {
  const int trigger = config::kL0CompactionTrigger;
  LevelDebt debt = ComputeLevelDebt(0, trigger - 1,
                                    1000 * static_cast<uint64_t>(trigger - 1));
  EXPECT_EQ(debt.extra_files, 0);
  EXPECT_EQ(debt.extra_bytes, 0u);
}

TEST(CompactionDebtTest, L0AtTriggerIsZeroExtra) {
  const int trigger = config::kL0CompactionTrigger;
  LevelDebt debt = ComputeLevelDebt(0, trigger, 900);
  EXPECT_EQ(debt.extra_files, 0);
  EXPECT_EQ(debt.extra_bytes, 0u);
}

TEST(CompactionDebtTest, L0AboveTriggerCountsExtraFilesAndBytes) {
  const int trigger = config::kL0CompactionTrigger;
  const int files = trigger + 2;
  const uint64_t bytes = 500u * static_cast<uint64_t>(files);
  LevelDebt debt = ComputeLevelDebt(0, files, bytes);
  EXPECT_EQ(debt.extra_files, 2);
  EXPECT_EQ(debt.extra_bytes, bytes * 2u / static_cast<uint64_t>(files));
}

TEST(CompactionDebtTest, L1BelowAndAtCapAreZero) {
  const uint64_t cap = LevelMaxBytes(1);
  EXPECT_EQ(ComputeLevelDebt(1, 4, cap - 1).extra_bytes, 0u);
  EXPECT_EQ(ComputeLevelDebt(1, 4, cap).extra_bytes, 0u);
  EXPECT_EQ(ComputeLevelDebt(1, 4, cap - 1).extra_files, 0);
}

TEST(CompactionDebtTest, L1AboveCapIsExcessBytes) {
  const uint64_t cap = LevelMaxBytes(1);
  LevelDebt debt = ComputeLevelDebt(1, 8, cap + 123);
  EXPECT_EQ(debt.extra_bytes, 123u);
  EXPECT_EQ(debt.extra_files, 0);
}

TEST(CompactionDebtTest, L2UsesMultiplier) {
  const uint64_t l1 = LevelMaxBytes(1);
  const uint64_t l2 = LevelMaxBytes(2);
  EXPECT_EQ(l2, l1 * static_cast<uint64_t>(config::kLevelSizeMultiplier));
  EXPECT_EQ(ComputeLevelDebt(2, 3, l2).extra_bytes, 0u);
  EXPECT_EQ(ComputeLevelDebt(2, 3, l2 + 7).extra_bytes, 7u);
}

void ExpectValidAssignment(const std::vector<NodeTaskSlice>& slices,
                           int task_count, int node_count) {
  int total = 0;
  std::vector<int> per_node(static_cast<size_t>(std::max(node_count, 0)), 0);
  std::set<int> nodes_with_work;
  int prev_end = 0;
  for (const auto& slice : slices) {
    EXPECT_GT(slice.task_count, 0);
    EXPECT_GE(slice.node_index, 0);
    EXPECT_LT(slice.node_index, node_count);
    EXPECT_EQ(slice.task_begin, prev_end);
    prev_end = slice.task_begin + slice.task_count;
    total += slice.task_count;
    per_node[static_cast<size_t>(slice.node_index)] += slice.task_count;
    nodes_with_work.insert(slice.node_index);
  }
  EXPECT_EQ(total, std::max(task_count, 0));
  if (task_count > 0 && node_count > 0) {
    EXPECT_EQ(static_cast<int>(slices.size()),
              std::min(task_count, node_count));
    EXPECT_EQ(static_cast<int>(nodes_with_work.size()), slices.size());
  }
  if (task_count > 0 && node_count > 0) {
    const int q = task_count / node_count;
    const int r = task_count % node_count;
    int extras = 0;
    int zeros = 0;
    for (int n : per_node) {
      if (n == 0) {
        ++zeros;
        continue;
      }
      if (n == q + 1) {
        ++extras;
      } else {
        EXPECT_EQ(n, q);
      }
    }
    EXPECT_EQ(extras, r);
    EXPECT_EQ(zeros, std::max(0, node_count - task_count));
  }
}

TEST(CompactionAssignTest, MatrixHasNoEmptyBatchOrTailDump) {
  const int task_counts[] = {0, 1, 2, 3, 4, 5, 7, 10};
  const int node_counts[] = {1, 2, 3, 4, 6};
  for (int tasks : task_counts) {
    for (int nodes : node_counts) {
      for (uint64_t start = 0; start < static_cast<uint64_t>(nodes) + 3;
           ++start) {
        auto slices = AssignSubcompactionTasks(tasks, nodes, start);
        ExpectValidAssignment(slices, tasks, nodes);
      }
    }
  }
}

TEST(CompactionAssignTest, RotationIsReproducibleAndMovesStart) {
  auto a = AssignSubcompactionTasks(5, 3, 0);
  auto b = AssignSubcompactionTasks(5, 3, 0);
  ASSERT_EQ(a.size(), b.size());
  for (size_t i = 0; i < a.size(); ++i) {
    EXPECT_EQ(a[i].node_index, b[i].node_index);
    EXPECT_EQ(a[i].task_begin, b[i].task_begin);
    EXPECT_EQ(a[i].task_count, b[i].task_count);
  }
  auto c = AssignSubcompactionTasks(5, 3, 1);
  ASSERT_EQ(c.size(), 3u);
  EXPECT_EQ(c[0].node_index, 1);
  EXPECT_EQ(c[0].task_count, 2);
  EXPECT_EQ(c[1].node_index, 2);
  EXPECT_EQ(c[1].task_count, 2);
  EXPECT_EQ(c[2].node_index, 0);
  EXPECT_EQ(c[2].task_count, 1);
}

TEST(CompactionAssignTest, NodeZeroSliceIsNotAlwaysTaskPrefix) {
  auto slices = AssignSubcompactionTasks(5, 3, 1);
  ASSERT_EQ(slices.size(), 3u);
  int node0_begin = -1;
  int first_begin = slices.front().task_begin;
  for (const auto& slice : slices) {
    if (slice.node_index == 0) {
      node0_begin = slice.task_begin;
    }
  }
  ASSERT_GE(node0_begin, 0);
  EXPECT_GT(node0_begin, first_begin);
}

TEST(CompactionAssignTest, FewerTasksThanNodesNoEmptyBatch) {
  auto slices = AssignSubcompactionTasks(1, 4, 2);
  ASSERT_EQ(slices.size(), 1u);
  EXPECT_EQ(slices[0].node_index, 2);
  EXPECT_EQ(slices[0].task_count, 1);
  EXPECT_EQ(slices[0].task_begin, 0);
}

TEST(CompactionAdmissionTest, RepeatedScheduleDoesNotExceedLimits) {
  AdmissionState state;
  for (int i = 0; i < config::kMaxQueuedOrRunningCompaction; ++i) {
    ASSERT_TRUE(AdmissionAllows(state, BgWorkKind::kCompaction));
    AdmissionNoteQueued(&state, BgWorkKind::kCompaction);
  }
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kCompaction));
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  EXPECT_EQ(AdmissionCompactionInFlight(state),
            config::kMaxQueuedOrRunningCompaction);
  EXPECT_EQ(AdmissionFlushInFlight(state), config::kMaxQueuedOrRunningFlush);
}

TEST(CompactionAdmissionTest, FlushPreferredWhenFlushSlotFree) {
  AdmissionState state;
  BgWorkKind kind = BgWorkKind::kCompaction;
  EXPECT_TRUE(SelectAdmittedBgWork(state, /*want_flush=*/true,
                                   /*want_edit=*/false, /*want_compact=*/true,
                                   &kind));
  EXPECT_EQ(kind, BgWorkKind::kFlush);
}

TEST(CompactionAdmissionTest, PendingEditPreferredOverFlush) {
  AdmissionState state;
  BgWorkKind kind = BgWorkKind::kFlush;
  EXPECT_TRUE(SelectAdmittedBgWork(state, /*want_flush=*/true,
                                   /*want_edit=*/true,
                                   /*want_compact=*/true, &kind));
  EXPECT_EQ(kind, BgWorkKind::kEdit);
}

TEST(CompactionAdmissionTest, PendingEditSchedulesWhenCompactionCapFull) {
  AdmissionState state;
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  AdmissionNoteStarted(&state, BgWorkKind::kFlush);
  for (int i = 0; i < config::kMaxQueuedOrRunningCompaction; ++i) {
    AdmissionNoteQueued(&state, BgWorkKind::kCompaction);
    AdmissionNoteStarted(&state, BgWorkKind::kCompaction);
  }
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kCompaction));

  // The drain token stays schedulable at the other caps.
  BgWorkKind kind = BgWorkKind::kFlush;
  EXPECT_TRUE(SelectAdmittedBgWork(state, /*want_flush=*/true,
                                   /*want_edit=*/true,
                                   /*want_compact=*/true, &kind));
  EXPECT_EQ(kind, BgWorkKind::kEdit);

  // One in-flight drainer is enough; a second edit token is not admitted, and
  // pending edits cannot leak extra flush/compaction work past the full caps.
  AdmissionNoteQueued(&state, BgWorkKind::kEdit);
  EXPECT_FALSE(SelectAdmittedBgWork(state, /*want_flush=*/true,
                                    /*want_edit=*/true, /*want_compact=*/true,
                                    &kind));

  // After the drainer finishes, the next pending edit is admitted again.
  AdmissionNoteStarted(&state, BgWorkKind::kEdit);
  AdmissionNoteFinished(&state, BgWorkKind::kEdit);
  EXPECT_TRUE(SelectAdmittedBgWork(state, /*want_flush=*/true,
                                   /*want_edit=*/true,
                                   /*want_compact=*/true, &kind));
  EXPECT_EQ(kind, BgWorkKind::kEdit);
}

TEST(CompactionAdmissionTest, EditTokenDoesNotConsumeOtherCaps) {
  AdmissionState state;
  AdmissionNoteQueued(&state, BgWorkKind::kEdit);
  AdmissionNoteStarted(&state, BgWorkKind::kEdit);
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush));
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kCompaction));
  EXPECT_EQ(AdmissionFlushInFlight(state), 0);
  EXPECT_EQ(AdmissionCompactionInFlight(state), 0);
  EXPECT_EQ(AdmissionEditInFlight(state), 1);
}

TEST(CompactionAdmissionTest, ResetClearsQueuedFlushSoUnfreezeCanAdmit) {
  AdmissionState state;
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  EXPECT_EQ(AdmissionFlushInFlight(state), 1);
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  AdmissionReset(&state);
  EXPECT_EQ(AdmissionFlushInFlight(state), 0);
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush));
  BgWorkKind kind = BgWorkKind::kCompaction;
  EXPECT_TRUE(SelectAdmittedBgWork(state, true, false, false, &kind));
  EXPECT_EQ(kind, BgWorkKind::kFlush);
}

TEST(CompactionAdmissionTest, ImmFlushingStillOccupiesQuota) {
  AdmissionState state;
  ASSERT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  AdmissionNoteStarted(&state, BgWorkKind::kFlush);
  EXPECT_EQ(state.flush_queued, 0);
  EXPECT_EQ(state.flush_running, 1);
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  for (int i = 0; i < config::kMaxQueuedOrRunningCompaction; ++i) {
    ASSERT_TRUE(AdmissionAllows(state, BgWorkKind::kCompaction));
    AdmissionNoteQueued(&state, BgWorkKind::kCompaction);
    AdmissionNoteStarted(&state, BgWorkKind::kCompaction);
  }
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kCompaction));
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  AdmissionNoteFinished(&state, BgWorkKind::kFlush);
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush));
}

TEST(CompactionAdmissionTest, TwoContextsOwnIndependentFlushTokens) {
  AdmissionState state;
  FlushTokenState old_context;
  FlushTokenState new_context;

  ASSERT_TRUE(old_context.Queue(17));
  ASSERT_TRUE(old_context.Start(17));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  AdmissionNoteStarted(&state, BgWorkKind::kFlush);

  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush, 2));
  ASSERT_TRUE(new_context.Queue(18));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  ASSERT_TRUE(new_context.Start(18));
  AdmissionNoteStarted(&state, BgWorkKind::kFlush);
  EXPECT_EQ(AdmissionFlushInFlight(state), 2);

  old_context.Invalidate();
  AdmissionNoteFinished(&state, BgWorkKind::kFlush);
  ASSERT_TRUE(old_context.Queue(19));
  ASSERT_TRUE(old_context.Start(19));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  AdmissionNoteStarted(&state, BgWorkKind::kFlush);

  EXPECT_FALSE(old_context.Finish(17));
  EXPECT_EQ(old_context.running, 19u);
  EXPECT_EQ(new_context.running, 18u);
  EXPECT_TRUE(new_context.Finish(18));
  EXPECT_FALSE(new_context.Finish(18));
  EXPECT_TRUE(old_context.Finish(19));
  AdmissionNoteFinished(&state, BgWorkKind::kFlush);
  AdmissionNoteFinished(&state, BgWorkKind::kFlush);
  AdmissionNoteFinished(&state, BgWorkKind::kFlush);
  EXPECT_EQ(AdmissionFlushInFlight(state), 0);
}

TEST(CompactionAdmissionTest, ExistingSingleFlushCapacityRemainsEnforced) {
  AdmissionState state;
  FlushTokenState first;
  FlushTokenState second;
  ASSERT_TRUE(first.Queue(1));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush));
  EXPECT_TRUE(AdmissionAllows(state, BgWorkKind::kFlush, 2));
  EXPECT_TRUE(second.Queue(2));
  AdmissionNoteQueued(&state, BgWorkKind::kFlush);
  EXPECT_FALSE(AdmissionAllows(state, BgWorkKind::kFlush, 2));
  EXPECT_EQ(AdmissionFlushInFlight(state), 2);
}

TEST(ActiveComputeNodeCntTest, RejectsZeroNegativeAndAboveTopology) {
  EXPECT_TRUE(CheckActiveComputeNodeCnt(1, 3).ok());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(3, 3).ok());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(2, 3).ok());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(0, 3).IsInvalidArgument());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(-1, 3).IsInvalidArgument());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(-5, 3).IsInvalidArgument());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(4, 3).IsInvalidArgument());
  EXPECT_TRUE(CheckActiveComputeNodeCnt(1, 0).IsInvalidArgument());
}

class ReservationTestComparator : public Comparator {
 public:
  int Compare(const Slice& a, const Slice& b) const override {
    if (on_compare) on_compare(a, b);
    return a.compare(b);
  }
  const char* Name() const override { return "ReservationTestComparator"; }
  void FindShortestSeparator(std::string*, const Slice&) const override {}
  void FindShortSuccessor(std::string*) const override {}

  std::function<void(const Slice&, const Slice&)> on_compare;
};

}  // namespace

class VersionSetReservationTest : public testing::Test {
 protected:
  VersionSetReservationTest() {
    versions_.type = kMain;
    versions_.participating_owners_ = {0};
    versions_.self_node_id_.store(0);
    versions_.membership_confirmed_.store(true);
    versions_.SetReservationTable(&table_);
    files_.fileset.resize(config::kNumLevels);
  }

  void AddFile(int level, uint64_t number, const char* lo, const char* hi,
               uint64_t size = 1024) {
    auto& file = files_.fileset[level].emplace_back();
    file.number = number;
    file.file_size = size;
    file.smallest = InternalKey(lo, number, kTypeValue);
    file.largest = InternalKey(hi, number, kTypeValue);
  }

  void InstallL1Source() {
    AddFile(1, 10, "m", "p", LevelMaxBytes(1));
    AddFile(2, 20, "y", "z");
  }

  void Reserve(uint64_t file, int level, const char* lo, const char* hi,
               bool intra = false) {
    ReserveRequest req;
    req.job_id = 1;
    req.source_level = level;
    req.is_l0_intra = intra;
    req.input_files = {file};
    req.source_write = {lo, hi, level, false, intra};
    req.output_write.level = -1;
    req.grandparent_read.level = -1;
    ASSERT_LEVELDB_OK(table_.TryReserve(req));
  }

  void Interleave(Slice left, Slice right, std::function<void()> action) {
    comparator_.on_compare = [this, left, right, action](Slice a, Slice b) {
      if (fired_ || a != left || b != right) return;
      std::thread installer([&] {
        if (!mu_.TryLock()) return;
        fired_ = true;
        action();
        mu_.Unlock();
      });
      installer.join();
    };
  }

  std::unique_ptr<Compaction> Pick() {
    MutexLock lock(&mu_);
    return std::unique_ptr<Compaction>(versions_.PickCompaction(&mu_));
  }

  void ApplyRemoteReservations(const ReserveCompactionReply& reply) {
    versions_.ApplyReservedFileSnapshot(reply);
  }

  ReservationTestComparator comparator_;
  InternalKeyComparator internal_{&comparator_};
  Options options_;
  CompactionReservationTable table_{&comparator_};
  VersionSet versions_{"/unused", &options_, nullptr, &internal_, nullptr};
  port::Mutex mu_;
  FileSetAndMeta files_;
  bool fired_ = false;
};

TEST_F(VersionSetReservationTest,
       ReservationDuringSetupRejectsAndAdvancesCursor) {
  InstallL1Source();
  versions_.InstallFailoverFileset(files_);
  Interleave("z", "m", [&] { Reserve(99, 1, "n", "p"); });

  EXPECT_EQ(nullptr, Pick());
  ASSERT_TRUE(fired_);
  EXPECT_EQ(InternalKey("p", 10, kTypeValue).Encode().ToString(),
            versions_.ShardCursor(ShardId(1, "m")));
}

TEST_F(VersionSetReservationTest, TrivialMoveRejectsNewTargetOverlap) {
  InstallL1Source();
  versions_.InstallFailoverFileset(files_);
  Interleave("z", "m", [&] {
    Reserve(99, 2, "n", "o");
    AddFile(2, 30, "n", "o");
    versions_.InstallFailoverFileset(files_);
    ASSERT_LEVELDB_OK(table_.Release(1, 1, true));
  });

  EXPECT_EQ(nullptr, Pick());
  ASSERT_TRUE(fired_);
  EXPECT_EQ(0, table_.ReservedJobCount());
}

TEST_F(VersionSetReservationTest, RejectsAdditionalOverlapAtTargetLevel) {
  InstallL1Source();
  AddFile(2, 30, "m", "n");
  versions_.InstallFailoverFileset(files_);
  Interleave("z", "m", [&] {
    Reserve(99, 2, "o", "p");
    AddFile(2, 31, "o", "p");
    versions_.InstallFailoverFileset(files_);
    ASSERT_LEVELDB_OK(table_.Release(1, 1, true));
  });

  EXPECT_EQ(nullptr, Pick());
  EXPECT_TRUE(fired_);
}

TEST_F(VersionSetReservationTest, AllowsUnrelatedTargetLevelInstall) {
  InstallL1Source();
  versions_.InstallFailoverFileset(files_);
  Interleave("z", "m", [&] {
    Reserve(99, 2, "s", "t");
    AddFile(2, 30, "s", "t");
    versions_.InstallFailoverFileset(files_);
    ASSERT_LEVELDB_OK(table_.Release(1, 1, true));
  });

  const auto compaction = Pick();
  ASSERT_TRUE(fired_);
  ASSERT_NE(nullptr, compaction);
  EXPECT_EQ(1, compaction->num_input_files(0));
  EXPECT_EQ(0, compaction->num_input_files(1));
}

TEST_F(VersionSetReservationTest, AllowsOverlappingIntraL0OnDifferentFiles) {
  const int count =
      config::L0IntraCompactionTrigger() + 2 * config::L0IntraCompactionFanin();
  for (int i = 0; i < count; ++i) AddFile(0, i + 10, "a", "z");
  versions_.InstallFailoverFileset(files_);
  std::vector<CompactionSeed> seeds;
  EnumerateSeeds(0, versions_.current()->files_[0], &comparator_, &seeds);
  ASSERT_GE(seeds.size(), 2u);
  ASSERT_TRUE(seeds.front().is_l0_intra);
  Reserve(seeds.front().files.front()->number, 0, "a", "z", true);

  const auto compaction = Pick();
  ASSERT_NE(nullptr, compaction);
  EXPECT_TRUE(compaction->is_l0_intra());
  for (int i = 0; i < compaction->num_input_files(0); ++i) {
    EXPECT_FALSE(table_.ContainsFile(compaction->input(0, i)->number));
  }
}

TEST_F(VersionSetReservationTest, SecondaryChecksOutputIntervalAtNextLevel) {
  versions_.type = kClient;
  InstallL1Source();
  AddFile(2, 30, "m", "o");
  versions_.InstallFailoverFileset(files_);
  Interleave("z", "m", [&] {
    ReserveCompactionReply reply;
    auto* interval = reply.add_reserved_intervals();
    interval->set_level(2);
    interval->set_is_read(true);
    interval->set_lo("n");
    interval->set_hi("o");
    ApplyRemoteReservations(reply);
  });

  EXPECT_EQ(nullptr, Pick());
  EXPECT_TRUE(fired_);
}

TEST_F(VersionSetReservationTest, KeepsInputVersionAcrossScoreUnlock) {
  versions_.type = kClient;
  InstallL1Source();
  AddFile(0, 1, "a", "z");
  AddFile(0, 2, "b", "z");
  versions_.InstallFailoverFileset(files_);
  Version* initial = versions_.current();
  Interleave("b", "z", [&] {
    AddFile(2, 30, "s", "t");
    versions_.InstallFailoverFileset(files_);
  });

  const auto compaction = Pick();
  ASSERT_TRUE(fired_);
  ASSERT_NE(nullptr, compaction);
  EXPECT_EQ(initial, compaction->input_version_);
  EXPECT_NE(initial, versions_.current());
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
