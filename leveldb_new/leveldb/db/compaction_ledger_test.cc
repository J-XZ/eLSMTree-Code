#include "db/compaction_ledger.h"
#include "db/file_number_lease.h"

#include "gtest/gtest.h"
#include "leveldb/env.h"

#include <algorithm>

namespace leveldb {
namespace {

std::string TestLedgerPath(const char* name) {
  std::string directory;
  EXPECT_TRUE(Env::Posix()->GetTestDirectory(&directory).ok());
  return directory + "/compaction_ledger_" + name;
}

ReserveRequest Request(uint64_t job_id) {
  ReserveRequest req;
  req.job_id = job_id;
  req.source_level = 1;
  req.input_files = {job_id + 100};
  req.source_write = {"a", "z", 1, false};
  req.output_write = {"a", "z", 2, false};
  req.grandparent_read = {"a", "z", 3, true};
  return req;
}

void RemoveIfPresent(Env* env, const std::string& path) {
  env->RemoveFile(path);
}

bool HasState(const std::vector<std::pair<uint64_t, ReservationState>>& states,
              uint64_t job_id, ReservationState expected) {
  for (const auto& [id, state] : states) {
    if (id == job_id) {
      return state == expected;
    }
  }
  return false;
}

void AppendAndSync(CompactionLedger* ledger, const ReserveRequest& req) {
  ASSERT_TRUE(ledger->AppendReserve(req).ok());
  ASSERT_TRUE(ledger->Sync().ok());
}

TEST(CompactionLedgerTest, AppendAndRecoverReserveThenCommit) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("reserve_commit");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(1));
    ASSERT_TRUE(ledger.AppendRelease(1, 1, true).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  EXPECT_TRUE(HasState(states, 1, ReservationState::kCommitted));
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RecoverRestoresInflightAsExpired) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("dangling");
  RemoveIfPresent(env, path);
  ReserveRequest original = Request(2);
  original.shard_id = 7;
  original.owner_node_id = 3;
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, original);
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, nullptr, &jobs).ok());
  EXPECT_TRUE(HasState(states, 2, ReservationState::kReserved));
  ASSERT_EQ(jobs.size(), 1u);
  EXPECT_EQ(jobs[0].req.job_id, 2u);
  EXPECT_EQ(jobs[0].req.attempt, 1u);
  EXPECT_EQ(jobs[0].req.input_files, original.input_files);
  EXPECT_EQ(jobs[0].req.shard_id, 7u);
  EXPECT_EQ(jobs[0].req.owner_node_id, 3u);
  EXPECT_EQ(jobs[0].state, ReservationState::kReserved);
  CompactionReservationTable table(BytewiseComparator());
  ASSERT_TRUE(table.TryReserve(jobs[0].req).ok());
  EXPECT_TRUE(table.ContainsFile(original.input_files[0]));
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RecoversIntraL0Reservation) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("intra_l0");
  RemoveIfPresent(env, path);
  ReserveRequest intra = Request(1);
  intra.source_level = 0;
  intra.source_write = {"a", "z", 0, false, true};
  intra.is_l0_intra = true;
  intra.output_write.level = intra.grandparent_read.level = -1;
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, intra);
  }

  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, nullptr, &jobs).ok());
  ASSERT_EQ(1u, jobs.size());
  EXPECT_TRUE(jobs.front().req.is_l0_intra);
  EXPECT_TRUE(jobs.front().req.source_write.is_l0_intra);
  EXPECT_EQ(0, jobs.front().req.source_level);
  EXPECT_EQ(-1, jobs.front().req.output_write.level);
  EXPECT_EQ(-1, jobs.front().req.grandparent_read.level);
  EXPECT_EQ(intra.input_files, jobs.front().req.input_files);
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RepeatAbortIdempotent) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("repeat_abort");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(3));
    ASSERT_TRUE(ledger.AppendRelease(3, 1, false).ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(ledger.AppendRelease(3, 1, false).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  EXPECT_TRUE(HasState(states, 3, ReservationState::kAborted));
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest,
     CheckpointDropsHistoryAndRecoversWatermarkAndCursors) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("rotate");
  RemoveIfPresent(env, path);
  CompactionLedger ledger(env, path);
  ASSERT_TRUE(ledger.OpenForAppend().ok());
  AppendAndSync(&ledger, Request(4));
  ASSERT_TRUE(ledger.AppendCursor(5, "before").ok());
  ASSERT_TRUE(
      ledger.RotateWithCheckpoint(8194, {{5, "new"}, {7, ""}, {8, "next"}})
          .ok());

  CompactionLedger recovered(env, path);
  uint64_t watermark = 0;
  std::vector<std::string> cursors;
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states, &cursors, &watermark).ok());
  EXPECT_TRUE(states.empty());
  EXPECT_EQ(8194u, watermark);
  ASSERT_EQ(kPlannerShardCount, cursors.size());
  EXPECT_EQ("new", cursors[5]);
  EXPECT_TRUE(cursors[7].empty());
  EXPECT_EQ("next", cursors[8]);
  RemoveIfPresent(env, path);
}

class CheckpointFailureEnv : public EnvWrapper {
 public:
  CheckpointFailureEnv() : EnvWrapper(Env::Posix()) {}

  Status NewWritableFile(const std::string& path,
                         WritableFile** file) override {
    if (!path.ends_with(".checkpoint.tmp")) {
      return EnvWrapper::NewWritableFile(path, file);
    }
    if (fail_create) {
      *file = nullptr;
      return Status::IOError("checkpoint create failure");
    }
    *file = new UnwritableFile;
    return Status::OK();
  }

  bool fail_create = true;

 private:
  class UnwritableFile : public WritableFile {
   public:
    Status Append(const Slice&) override {
      return Status::IOError("checkpoint write failure");
    }
    Status Close() override { return Status::OK(); }
    Status Flush() override { return Status::OK(); }
    Status Sync() override { return Status::OK(); }
  };
};

TEST(CompactionLedgerTest,
     CheckpointPreparationFailureLeavesLedgerOpenAndIntact) {
  CheckpointFailureEnv env;
  const std::string path = TestLedgerPath("checkpoint_failure");
  RemoveIfPresent(&env, path);
  CompactionLedger ledger(&env, path);
  ASSERT_TRUE(ledger.OpenForAppend().ok());
  AppendAndSync(&ledger, Request(4));
  ASSERT_TRUE(ledger.AppendCursor(5, "old").ok());
  ASSERT_TRUE(ledger.AppendLease(2, kFileNumberLeaseCount, {7, 21}).ok());
  ASSERT_TRUE(ledger.Sync().ok());
  std::string before;
  ASSERT_TRUE(ReadFileToString(&env, path, &before).ok());

  for (bool fail_create : {true, false}) {
    env.fail_create = fail_create;
    EXPECT_TRUE(ledger.RotateWithCheckpoint(8194, {{5, "new"}}).IsIOError());
    std::string after;
    ASSERT_TRUE(ReadFileToString(&env, path, &after).ok());
    EXPECT_EQ(before, after);
    EXPECT_TRUE(env.FileExists(path + ".checkpoint.tmp").IsNotFound());
  }

  AppendAndSync(&ledger, Request(5));
  uint64_t watermark = 0;
  std::vector<std::string> cursors;
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(ledger.Recover(&states, &cursors, &watermark).ok());
  EXPECT_TRUE(HasState(states, 4, ReservationState::kReserved));
  EXPECT_TRUE(HasState(states, 5, ReservationState::kReserved));
  EXPECT_EQ("old", cursors[5]);
  EXPECT_EQ(4098u, watermark);
  RemoveIfPresent(&env, path);
}

TEST(CompactionLedgerTest, PartialTailIgnored) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("partial");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(5));
  }
  WritableFile* tail = nullptr;
  ASSERT_TRUE(env->NewAppendableFile(path, &tail).ok());
  ASSERT_TRUE(tail->Append(Slice("xyz", 3)).ok());
  ASSERT_TRUE(tail->Close().ok());
  delete tail;

  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  EXPECT_TRUE(HasState(states, 5, ReservationState::kReserved));
  EXPECT_EQ(states.size(), 1u);
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RecoverAdvancesNextId) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("next_id");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(3));
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  uint64_t max_id = 0;
  for (const auto& [id, state] : states) {
    (void)state;
    max_id = std::max(max_id, id);
  }
  EXPECT_EQ(max_id + 1, 4u);
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, CursorRoundTrip) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("cursor_roundtrip");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(1));
    ASSERT_TRUE(ledger.AppendCursor(7, "k7").ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(ledger.AppendRelease(1, 1, true).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<std::string> cursors;
  ASSERT_TRUE(recovered.Recover(&states, &cursors).ok());
  ASSERT_EQ(cursors.size(), kPlannerShardCount);
  EXPECT_EQ(cursors[7], "k7");
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    if (shard != 7) {
      EXPECT_EQ(cursors[shard], "") << "shard " << shard;
    }
  }
  EXPECT_TRUE(HasState(states, 1, ReservationState::kCommitted));
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, CursorLaterRecordWins) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("cursor_later_wins");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    ASSERT_TRUE(ledger.AppendCursor(3, "first").ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(ledger.AppendCursor(3, "second").ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<std::string> cursors;
  ASSERT_TRUE(recovered.Recover(&states, &cursors).ok());
  ASSERT_EQ(cursors.size(), kPlannerShardCount);
  EXPECT_EQ(cursors[3], "second");
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, CursorDoesNotStopJobRecover) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("cursor_mixed");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(9));
    ASSERT_TRUE(ledger.AppendCursor(0, "c0").ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(ledger.AppendRelease(9, 1, true).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  // Only the job output is requested; cursor records must be skipped, not
  // treated as a torn tail.
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  EXPECT_TRUE(HasState(states, 9, ReservationState::kCommitted));

  // Requesting both outputs yields the same job state plus the cursor.
  std::vector<std::string> cursors;
  ASSERT_TRUE(recovered.Recover(&states, &cursors).ok());
  EXPECT_TRUE(HasState(states, 9, ReservationState::kCommitted));
  ASSERT_EQ(cursors.size(), kPlannerShardCount);
  EXPECT_EQ(cursors[0], "c0");
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RecoverTakesMaxAttempt) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("max_attempt");
  RemoveIfPresent(env, path);
  ReserveRequest first = Request(8);
  first.attempt = 1;
  first.shard_id = 1;
  ReserveRequest second = first;
  second.attempt = 2;
  second.shard_id = 1;
  second.owner_node_id = 4;
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, first);
    AppendAndSync(&ledger, second);
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, nullptr, &jobs).ok());
  ASSERT_EQ(jobs.size(), 1u);
  EXPECT_EQ(jobs[0].req.attempt, 2u);
  EXPECT_EQ(jobs[0].req.owner_node_id, 4u);
  EXPECT_EQ(jobs[0].state, ReservationState::kReserved);
  RemoveIfPresent(env, path);
}

TEST(CompactionLedgerTest, RecoverIgnoresCommittedAndAborted) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("terminal");
  RemoveIfPresent(env, path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    AppendAndSync(&ledger, Request(11));
    ASSERT_TRUE(ledger.AppendRelease(11, 1, true).ok());
    ASSERT_TRUE(ledger.Sync().ok());
    AppendAndSync(&ledger, Request(12));
    ASSERT_TRUE(ledger.AppendRelease(12, 1, false).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, nullptr, &jobs).ok());
  EXPECT_TRUE(HasState(states, 11, ReservationState::kCommitted));
  EXPECT_TRUE(HasState(states, 12, ReservationState::kAborted));
  for (const RecoveredReservation& job : jobs) {
    EXPECT_TRUE(job.state == ReservationState::kCommitted ||
                job.state == ReservationState::kAborted);
  }
  RemoveIfPresent(env, path);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
