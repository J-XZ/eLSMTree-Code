#include "db/file_number_lease.h"

#include <set>
#include <string>
#include <vector>

#include "db/compaction_authority.h"
#include "db/compaction_ledger.h"
#include "gtest/gtest.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"

namespace leveldb {
namespace {

std::string TestLedgerPath(const char* name) {
  std::string directory;
  EXPECT_TRUE(Env::Posix()->GetTestDirectory(&directory).ok());
  return directory + "/file_number_lease_" + name;
}

// Full issuance pipeline against a real ledger file: Peek -> AppendLease +
// Sync -> CommitTake (the only order that may hand numbers to a caller).
Status IssueThroughLedger(CompactionLedger* ledger, FileNumberIssuer* issuer,
                          FileNumberRange* out) {
  const FileNumberRange range = issuer->Peek(kFileNumberLeaseCount);
  Status s = ledger->AppendLease(range.start, kFileNumberLeaseCount, {7, 21});
  if (!s.ok()) {
    return s;
  }
  s = ledger->Sync();
  if (!s.ok()) {
    return s;
  }
  issuer->CommitTake(range);
  *out = range;
  return Status::OK();
}

TEST(FileNumberLeaseTest, PeekIs4096AndExclusive) {
  FileNumberIssuer issuer(2);
  const FileNumberRange first = issuer.Peek(kFileNumberLeaseCount);
  EXPECT_EQ(first.start, 2u);
  EXPECT_EQ(first.limit, 2u + kFileNumberLeaseCount);

  // Numbers are not visible until CommitTake.
  EXPECT_EQ(issuer.next(), 2u);
  issuer.CommitTake(first);
  EXPECT_EQ(issuer.next(), first.limit);

  const FileNumberRange second = issuer.Peek(kFileNumberLeaseCount);
  EXPECT_EQ(second.start, first.limit);
  EXPECT_EQ(second.limit, second.start + kFileNumberLeaseCount);
}

TEST(FileNumberLeaseTest, LeaseRecordsPhysicalNodeAndBoot) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("physical_node_and_boot");
  env->RemoveFile(path);
  CompactionLedger ledger(env, path);
  FileNumberIssuer issuer(2);
  CompactionReservationTable table(BytewiseComparator());
  CompactionAuthority authority(&table, &ledger, &issuer);
  ASSERT_TRUE(authority.OpenLedgerForAppend().ok());

  const ProcessIdentity first{7, 19};
  const ProcessIdentity second{9, 19};
  const ProcessIdentity rebooted{7, 20};
  FileNumberRange range1, range2, range3;
  ASSERT_TRUE(authority.LeaseFileNumbers(1, 1, first, &range1).ok());
  ASSERT_TRUE(authority.LeaseFileNumbers(1, 1, second, &range2).ok());
  ASSERT_TRUE(authority.LeaseFileNumbers(1, 1, rebooted, &range3).ok());
  EXPECT_TRUE(
      authority.LeaseFileNumbers(1, 1, {7, 0}, &range3).IsInvalidArgument());

  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecordedFileNumberLease> leases;
  uint64_t watermark = 0;
  ASSERT_TRUE(
      ledger.Recover(&states, nullptr, &watermark, nullptr, &leases).ok());
  ASSERT_EQ(leases.size(), 3u);
  EXPECT_TRUE(leases[0].requester == first);
  EXPECT_TRUE(leases[1].requester == second);
  EXPECT_TRUE(leases[2].requester == rebooted);
  EXPECT_EQ(leases[0].range.start, range1.start);
  EXPECT_EQ(leases[1].range.start, range2.start);
  EXPECT_EQ(leases[2].range.start, range3.start);
  EXPECT_EQ(watermark, range3.limit);

  ASSERT_TRUE(ledger.RotateWithCheckpoint(issuer.next(), {}).ok());
  const auto owned = authority.FileNumberLeasesFor(first);
  ASSERT_EQ(owned.size(), 1u);
  EXPECT_EQ(owned.front().start, range1.start);
  EXPECT_EQ(owned.front().limit, range1.limit);
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, RejectWrongCount) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("wrong_count");
  env->RemoveFile(path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    FileNumberIssuer issuer(2);
    FileNumberRange granted;
    const FileNumberRange peeked = issuer.Peek(kFileNumberLeaseCount);
    // Issuing with a wrong count must be rejected before any visibility.
    EXPECT_TRUE(
        ledger.AppendLease(peeked.start, 1, {7, 21}).IsInvalidArgument());
    // The correct path still works afterwards in the same file.
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &granted).ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<std::string> cursors;
  uint64_t hi = 0;
  ASSERT_TRUE(recovered.Recover(&states, &cursors, &hi).ok());
  EXPECT_EQ(hi, 2u + kFileNumberLeaseCount);  // wrong-count record ignored
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, LeasePersistedBeforeVisible) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("persist_before_visible");
  env->RemoveFile(path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    FileNumberIssuer issuer(2);
    // Peek without append: nothing is durable, recovery must not see it.
    const FileNumberRange ghost = issuer.Peek(kFileNumberLeaseCount);
    (void)ghost;
    FileNumberRange granted;
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &granted).ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  uint64_t hi = 0;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, &hi).ok());
  EXPECT_EQ(hi, 2u + kFileNumberLeaseCount);
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, LaterLeaseWinsHiWater) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("later_wins");
  env->RemoveFile(path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    FileNumberIssuer issuer(2);
    FileNumberRange first;
    FileNumberRange second;
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &first).ok());
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &second).ok());
    EXPECT_EQ(second.start, first.limit);
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  uint64_t hi = 0;
  ASSERT_TRUE(recovered.Recover(&states, nullptr, &hi).ok());
  EXPECT_EQ(hi, 2u + 2 * kFileNumberLeaseCount);
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, WatermarkSurvivesCheckpointRotation) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("rotate_watermark");
  env->RemoveFile(path);
  FileNumberIssuer issuer(2);
  CompactionLedger ledger(env, path);
  ASSERT_TRUE(ledger.OpenForAppend().ok());
  FileNumberRange granted;
  ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &granted).ok());

  ASSERT_TRUE(ledger.RotateWithCheckpoint(issuer.next(), {}).ok());
  std::vector<std::pair<uint64_t, ReservationState>> states;
  uint64_t hi = 0;
  ASSERT_TRUE(ledger.Recover(&states, nullptr, &hi).ok());
  EXPECT_EQ(hi, issuer.next());
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, CursorAndLeaseIndependent) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("cursor_and_lease");
  env->RemoveFile(path);
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    FileNumberIssuer issuer(2);
    FileNumberRange granted;
    ASSERT_TRUE(ledger.AppendCursor(7, "c7").ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &granted).ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<std::string> cursors;
  uint64_t hi = 0;
  ASSERT_TRUE(recovered.Recover(&states, &cursors, &hi).ok());
  EXPECT_EQ(cursors.at(7), "c7");
  EXPECT_EQ(hi, 2u + kFileNumberLeaseCount);
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, JobRecoverSkipsLeaseWhenHiNull) {
  Env* env = Env::Posix();
  const std::string path = TestLedgerPath("job_recover_skips");
  env->RemoveFile(path);
  ReserveRequest req;
  req.job_id = 11;
  req.source_level = 1;
  req.input_files = {200};
  req.source_write = {"a", "z", 1, false};
  req.output_write.level = -1;
  req.grandparent_read.level = -1;
  {
    CompactionLedger ledger(env, path);
    ASSERT_TRUE(ledger.OpenForAppend().ok());
    FileNumberIssuer issuer(2);
    FileNumberRange granted;
    ASSERT_TRUE(ledger.AppendReserve(req).ok());
    ASSERT_TRUE(ledger.Sync().ok());
    ASSERT_TRUE(IssueThroughLedger(&ledger, &issuer, &granted).ok());
    ASSERT_TRUE(ledger.AppendRelease(11, 1, true).ok());
    ASSERT_TRUE(ledger.Sync().ok());
  }
  CompactionLedger recovered(env, path);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(recovered.Recover(&states).ok());
  bool found = false;
  for (const auto& [id, state] : states) {
    if (id == 11) {
      found = state == ReservationState::kCommitted;
    }
  }
  EXPECT_TRUE(found);
  env->RemoveFile(path);
}

TEST(FileNumberLeaseTest, CacheTakeOneIsSequential) {
  FileNumberLeaseCache cache;
  ASSERT_TRUE(cache.Empty());
  cache.Install({10, 13});
  EXPECT_FALSE(cache.Empty());
  EXPECT_EQ(cache.TakeOne(), 10u);
  EXPECT_EQ(cache.TakeOne(), 11u);
  EXPECT_EQ(cache.TakeOne(), 12u);
  EXPECT_TRUE(cache.Empty());

  // Non-aligned install still exhausts correctly.
  cache.Install({20, 21});
  EXPECT_FALSE(cache.Empty());
  EXPECT_EQ(cache.TakeOne(), 20u);
  EXPECT_TRUE(cache.Empty());
}

TEST(FileNumberLeaseTest, InsertFileNumbersIntoPendingCoversHalfOpenInterval) {
  std::set<uint64_t> pending;
  InsertFileNumbersIntoPending(&pending, FileNumberRange{10, 14});
  EXPECT_EQ(pending.size(), 4u);
  for (uint64_t n = 10; n < 14; ++n) {
    EXPECT_EQ(pending.count(n), 1u) << "missing " << n;
  }
  EXPECT_EQ(pending.count(9), 0u);
  EXPECT_EQ(pending.count(14), 0u);
}

TEST(FileNumberLeaseTest, EraseOnlyRemainingNumbersInHalfOpenLease) {
  std::set<uint64_t> pending{9, 10, 12, 13, 14};
  EraseFileNumbersFromPending(&pending, {10, 14});
  EXPECT_EQ(pending, (std::set<uint64_t>{9, 14}));
  EraseFileNumbersFromPending(&pending, {10, 14});
  EraseFileNumbersFromPending(&pending, {15, 9});
  EXPECT_EQ(pending, (std::set<uint64_t>{9, 14}));
}

TEST(FileNumberLeaseTest, InsertFileNumbersIntoPending4096) {
  std::set<uint64_t> pending;
  const uint64_t start = 100;
  InsertFileNumbersIntoPending(
      &pending, FileNumberRange{start, start + kFileNumberLeaseCount});
  EXPECT_EQ(pending.size(), static_cast<size_t>(kFileNumberLeaseCount));
  EXPECT_EQ(pending.count(start), 1u);
  EXPECT_EQ(pending.count(start + kFileNumberLeaseCount - 1), 1u);
  EXPECT_EQ(pending.count(start + kFileNumberLeaseCount), 0u);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
