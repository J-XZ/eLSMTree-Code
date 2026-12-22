#include "db/compaction_authority.h"
#include "db/compaction_plan_digest.h"
#include "db/planner_shard.h"

#include <algorithm>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "db/compaction_ledger.h"
#include "db/file_number_lease.h"
#include "db/tombstone_gc.h"
#include "gtest/gtest.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"

namespace leveldb {
namespace {

ReserveRequest MakeRequest(uint64_t job_id) {
  ReserveRequest req;
  req.job_id = job_id;
  req.source_level = 1;
  req.input_files = {job_id + 500};
  req.source_write = {"a", "z", 1, false};
  req.output_write.level = -1;
  req.grandparent_read.level = -1;
  return req;
}

class AuthorityHarness {
 public:
  AuthorityHarness()
      : table_(BytewiseComparator()),
        ledger_(Env::Posix(), path_),
        issuer_(2),
        authority_(&table_, &ledger_, &issuer_) {
    Env::Posix()->RemoveFile(path_);
    EXPECT_TRUE(ledger_.OpenForAppend().ok());
  }

  ~AuthorityHarness() { Env::Posix()->RemoveFile(path_); }

  Status Reserve(ReserveRequest* req) {
    Status s = authority_.TryReserveInMemory(req);
    return s.ok() ? authority_.PersistReserve(*req) : s;
  }

  CompactionReservationTable* table() { return &table_; }
  CompactionLedger* ledger() { return &ledger_; }
  FileNumberIssuer* issuer() { return &issuer_; }
  CompactionAuthority* authority() { return &authority_; }

 private:
  std::string path_ = "/tmp/commandcode_authority_test_ledger";
  CompactionReservationTable table_;
  CompactionLedger ledger_;
  FileNumberIssuer issuer_;
  CompactionAuthority authority_;
};

TEST(CompactionAuthorityTest, LeaseRequiresMatchingEpoch) {
  AuthorityHarness harness;
  harness.authority()->SetEpoch({3, 9});
  FileNumberRange range;
  // Wrong epoch is fenced and the issuer watermark stays untouched.
  Status s = harness.authority()->LeaseFileNumbers(8, 1, {7, 21}, &range);
  ASSERT_TRUE(s.IsInvalidArgument());
  EXPECT_EQ(harness.issuer()->next(), 2u);

  const uint64_t before = harness.issuer()->next();
  s = harness.authority()->LeaseFileNumbers(9, 1, {7, 21}, &range);
  ASSERT_TRUE(s.ok());
  EXPECT_EQ(range.start, before);
  EXPECT_EQ(range.limit, before + kFileNumberLeaseCount);
  EXPECT_EQ(harness.issuer()->next(), range.limit);
}

TEST(CompactionAuthorityTest, FencedOwnerOnlyAbortsUncommittedAttempts) {
  AuthorityHarness harness;
  auto release = [&](const ReserveRequest& req, bool committed) {
    return harness.authority()->PersistAndReleaseJob(
        req.job_id, req.attempt, committed, kInvalidPlannerShard, Slice(),
        false, {});
  };
  auto committed = MakeRequest(30);
  committed.owner_node_id = 4;
  ASSERT_TRUE(harness.Reserve(&committed).ok());
  ASSERT_TRUE(release(committed, true).ok());
  auto pending = MakeRequest(31);
  pending.owner_node_id = 4;
  ASSERT_TRUE(harness.Reserve(&pending).ok());
  auto surviving = MakeRequest(32);
  surviving.owner_node_id = 7;
  surviving.source_write = {"zz", "zzz", 1, false};
  ASSERT_TRUE(harness.Reserve(&surviving).ok());

  harness.authority()->SetMembershipEpoch(2);
  EXPECT_TRUE(
      harness.authority()
          ->CheckCommit(surviving.job_id, surviving.attempt, surviving.epoch, 1)
          .ok());
  harness.authority()->FenceOwner(4);
  std::vector<CompactionAttempt> aborted;
  ASSERT_TRUE(harness.authority()->AbortOwner(4, &aborted).ok());
  EXPECT_EQ(
      aborted,
      (std::vector<CompactionAttempt>{{pending.job_id, pending.attempt}}));
  EXPECT_EQ(
      harness.authority()->CommittedAttempts(4),
      (std::set<CompactionAttempt>{{committed.job_id, committed.attempt}}));
  EXPECT_TRUE(
      harness.table()->ContainsJob(surviving.job_id, surviving.attempt));
  EXPECT_EQ(harness.table()->ReservedJobCount(), 1);
  EXPECT_TRUE(harness.authority()->AbortOwner(4, &aborted).ok());
  EXPECT_EQ(aborted.size(), 1u);
}

TEST(CompactionAuthorityTest, LeaseSyncFailureDoesNotAdvance) {
  // A ledger that was never opened makes AppendLease fail; the caller must
  // never see numbers and the issuer must not move.
  CompactionReservationTable table(BytewiseComparator());
  const std::string path = "/tmp/commandcode_authority_unopened";
  Env::Posix()->RemoveFile(path);
  CompactionLedger unopened(Env::Posix(), path);
  FileNumberIssuer issuer(2);
  CompactionAuthority authority(&table, &unopened, &issuer);
  FileNumberRange range;
  const Status s =
      authority.LeaseFileNumbers(authority.epoch().epoch, 1, {7, 21}, &range);
  EXPECT_FALSE(s.ok());
  EXPECT_EQ(issuer.next(), 2u);
}

TEST(CompactionAuthorityTest, AbortIsIdempotentWithoutAnotherLedgerWrite) {
  AuthorityHarness harness;
  ReserveRequest req = MakeRequest(21);
  ASSERT_TRUE(harness.Reserve(&req).ok());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 1);

  auto abort = [&] {
    return harness.authority()->PersistAndReleaseJob(
        req.job_id, req.attempt, false, kInvalidPlannerShard, Slice(), false,
        {});
  };
  ASSERT_TRUE(abort().ok());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
  std::string checkpoint;
  ASSERT_TRUE(
      ReadFileToString(Env::Posix(), harness.ledger()->filename(), &checkpoint)
          .ok());
  EXPECT_TRUE(abort().IsNotFound());
  std::string after_retry;
  ASSERT_TRUE(
      ReadFileToString(Env::Posix(), harness.ledger()->filename(), &after_retry)
          .ok());
  EXPECT_EQ(checkpoint, after_retry);
  ASSERT_TRUE(harness.Reserve(&req).ok());
}

TEST(CompactionAuthorityTest,
     SplitReserveAndOutOfOrderReleaseKeepNewestCheckpoint) {
  AuthorityHarness harness;
  ReserveRequest first = MakeRequest(0);
  first.source_write = {"a", "m", 1, false};
  ReserveRequest second = MakeRequest(0);
  second.input_files = {999};
  second.source_write = {"n", "z", 1, false};

  ASSERT_TRUE(harness.authority()->TryReserveInMemory(&first).ok());
  EXPECT_TRUE(harness.table()->ContainsFile(first.input_files[0]));
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(harness.ledger()->Recover(&states).ok());
  EXPECT_TRUE(states.empty());
  ASSERT_TRUE(harness.authority()->PersistReserve(first).ok());
  ASSERT_TRUE(harness.ledger()->Recover(&states).ok());
  ASSERT_EQ(1u, states.size());
  EXPECT_EQ(std::make_pair(first.job_id, ReservationState::kReserved),
            states.front());
  ASSERT_TRUE(harness.Reserve(&second).ok());

  FileNumberRange leased;
  ASSERT_TRUE(
      harness.authority()->LeaseFileNumbers(1, 1, {7, 21}, &leased).ok());
  ASSERT_TRUE(harness.authority()
                  ->PersistAndReleaseJob(second.job_id, second.attempt, true, 8,
                                         "second", true,
                                         {{5, "first"}, {8, "second"}}, 2)
                  .ok());
  std::vector<std::string> cursors;
  ASSERT_TRUE(harness.ledger()->Recover(&states, &cursors).ok());
  EXPECT_EQ(cursors[8], "second");
  EXPECT_NE(
      states.end(),
      std::find(states.begin(), states.end(),
                std::make_pair(second.job_id, ReservationState::kCommitted)));

  ASSERT_TRUE(harness.authority()
                  ->PersistAndReleaseJob(first.job_id, first.attempt, true, 5,
                                         "first", true, {{5, "first"}}, 1)
                  .ok());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
  uint64_t watermark = 0;
  ASSERT_TRUE(harness.ledger()->Recover(&states, &cursors, &watermark).ok());
  EXPECT_TRUE(states.empty());
  EXPECT_EQ(leased.limit, watermark);
  EXPECT_EQ("first", cursors[5]);
  EXPECT_EQ("second", cursors[8]);
}

TEST(CompactionAuthorityTest, RetiresCheckpointedReceiptsAfterTakeover) {
  AuthorityHarness harness;
  auto req = MakeRequest(0);
  ASSERT_TRUE(harness.Reserve(&req).ok());
  ASSERT_TRUE(harness.authority()
                  ->PersistAndReleaseJob(req.job_id, req.attempt, true,
                                         kInvalidPlannerShard, {}, false, {})
                  .ok());

  CompactionReservationTable table(BytewiseComparator());
  CompactionAuthority recovered(&table, harness.ledger(), harness.issuer());
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  ASSERT_TRUE(recovered.RecoverLedger(&states, nullptr, nullptr, &jobs).ok());
  ASSERT_TRUE(jobs.empty());
  const uint64_t next = req.job_id + 1024;
  recovered.SetNextJobId(next);
  const CompactionAttempt old{req.job_id, req.attempt};
  EXPECT_EQ(recovered.RetiredAttempts({old, {next, 1}, {next + 1, 1}}),
            (std::vector<CompactionAttempt>{old}));

  auto live = MakeRequest(0);
  ASSERT_TRUE(recovered.TryReserveInMemory(&live).ok());
  ASSERT_EQ(next, live.job_id);
  EXPECT_TRUE(recovered.RetiredAttempts({{next, 1}}).empty());
  ASSERT_TRUE(recovered.PersistReserve(live).ok());
  EXPECT_TRUE(recovered.RetiredAttempts({{next, 1}}).empty());
}

TEST(CompactionAuthorityTest, RetiresOnlySupersededAttemptDuringRecovery) {
  AuthorityHarness harness;
  auto req = MakeRequest(1);
  req.attempt = 2;
  ASSERT_TRUE(harness.ledger()->AppendReserve(req).ok());
  ASSERT_TRUE(harness.ledger()->Sync().ok());
  std::vector<std::pair<uint64_t, ReservationState>> states;
  std::vector<RecoveredReservation> jobs;
  auto* authority = harness.authority();
  ASSERT_TRUE(authority->RecoverLedger(&states, nullptr, nullptr, &jobs).ok());
  ASSERT_EQ(1u, jobs.size());
  authority->SetNextJobId(2);
  EXPECT_TRUE(authority->RetiredAttempts({{1, 2}}).empty());
  ASSERT_TRUE(harness.table()->TryReserve(jobs.front().req).ok());
  EXPECT_EQ(authority->RetiredAttempts({{1, 1}, {1, 2}}),
            (std::vector<CompactionAttempt>{{1, 1}}));
}

TEST(CompactionAuthorityTest,
     ConcurrentLeasesReservationsAndCheckpointRotation) {
  AuthorityHarness harness;
  constexpr int kThreads = 3;
  constexpr int kRounds = 24;
  std::thread workers[kThreads];
  std::vector<uint64_t> ranges[kThreads];
  for (int worker = 0; worker < kThreads; ++worker) {
    workers[worker] = std::thread([&, worker] {
      for (int i = 0; i < kRounds; ++i) {
        FileNumberRange range;
        ASSERT_TRUE(
            harness.authority()->LeaseFileNumbers(1, 1, {7, 21}, &range).ok());
        ranges[worker].push_back(range.start);
        const std::string key(1, 'a' + worker);
        ReserveRequest req = MakeRequest(0);
        req.input_files = {1u + static_cast<uint64_t>(worker)};
        req.source_write = {key, key, 1, false};
        ASSERT_TRUE(harness.Reserve(&req).ok());
        ASSERT_TRUE(harness.authority()
                        ->PersistAndReleaseJob(req.job_id, req.attempt, false,
                                               kInvalidPlannerShard, Slice(),
                                               false, {})
                        .ok());
      }
    });
  }
  for (auto& worker : workers) worker.join();
  std::vector<uint64_t> issued;
  for (const auto& range : ranges) {
    issued.insert(issued.end(), range.begin(), range.end());
  }
  std::sort(issued.begin(), issued.end());
  ASSERT_EQ(issued.size(), kThreads * kRounds);
  for (size_t i = 0; i < issued.size(); ++i) {
    EXPECT_EQ(issued[i], 2 + i * kFileNumberLeaseCount);
  }
  std::vector<std::pair<uint64_t, ReservationState>> states;
  uint64_t watermark = 0;
  ASSERT_TRUE(harness.ledger()->Recover(&states, nullptr, &watermark).ok());
  EXPECT_TRUE(states.empty());
  EXPECT_EQ(watermark, issued.back() + kFileNumberLeaseCount);
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
}

TEST(CompactionAuthorityTest, ReserveAllocatesJobIdWhenZero) {
  AuthorityHarness harness;
  ReserveRequest first = MakeRequest(0);
  ReserveRequest second = MakeRequest(0);
  // id 0 = "assign me"; make inputs/intervals disjoint so only the id
  // allocation is under test.
  first.source_write = {"a", "m", 1, false};
  second.input_files = {999};
  second.source_write = {"n", "z", 1, false};
  ASSERT_TRUE(harness.Reserve(&first).ok());
  ASSERT_TRUE(harness.Reserve(&second).ok());
  // Distinct, monotonically increasing ids assigned by the Authority.
  EXPECT_GT(first.job_id, 0u);
  EXPECT_GT(second.job_id, first.job_id);
  EXPECT_TRUE(harness.table()->ContainsJob(first.job_id, first.attempt));
  EXPECT_TRUE(harness.table()->ContainsJob(second.job_id, second.attempt));
}

TEST(CompactionAuthorityTest, CheckCommitFencesEpochAndUnknownJob) {
  AuthorityHarness harness;
  harness.authority()->SetEpoch({5, 7});
  ReserveRequest req = MakeRequest(30);
  req.epoch = 7;
  ASSERT_TRUE(harness.Reserve(&req).ok());

  EXPECT_TRUE(harness.authority()
                  ->CheckCommit(req.job_id, req.attempt, 6, 1)
                  .IsInvalidArgument());
  EXPECT_TRUE(harness.authority()
                  ->CheckCommit(/*unknown job*/ 999, 1, 7, 1)
                  .IsNotFound());
  EXPECT_TRUE(
      harness.authority()->CheckCommit(req.job_id, req.attempt, 7, 1).ok());
}

TEST(CompactionAuthorityTest, MainAuthorityCasAndRecovery) {
  MainAuthorityRecord first{1,
                            MainAuthorityState::kReady,
                            8,
                            25,
                            "10.10.1.9:9000",
                            4,
                            {8, 3, 6},
                            7,
                            2,
                            {{1, 6}, {3, 3}},
                            true,
                            1,
                            1,
                            std::string("a\0b", 3),
                            "capabilities v1"};
  ASSERT_TRUE(CheckMainAuthorityCas(nullptr, -1, -1, first).ok());
  auto data = EncodeMainAuthority(first);
  MainAuthorityRecord decoded;
  ASSERT_TRUE(DecodeMainAuthority(data, &decoded).ok());
  EXPECT_EQ(decoded, first);
  data.pop_back();
  EXPECT_TRUE(DecodeMainAuthority(data, &decoded).IsCorruption());

  auto next = first;
  next.authority_epoch++;
  next.main_node_id = 9;
  next.main_boot_inc = 42;
  next.main_rpc_endpoint = "10.10.1.10:9000";
  EXPECT_TRUE(CheckMainAuthorityCas(&first, 0, 0, next).ok());
  next.state = MainAuthorityState::kRecovering;
  EXPECT_TRUE(CheckMainAuthorityCas(nullptr, -1, -1, next).IsAborted());
  auto same_host = next;
  same_host.main_node_id = first.main_node_id;
  same_host.main_rpc_endpoint = first.main_rpc_endpoint;
  ASSERT_TRUE(CheckMainAuthorityCas(&first, 0, 0, same_host).ok());
  same_host.main_boot_inc = first.main_boot_inc;
  EXPECT_TRUE(CheckMainAuthorityCas(&first, 0, 0, same_host).IsAborted());
  auto single = first;
  single.ordered_live_compute_nodes = {8};
  EXPECT_TRUE(CheckMainAuthorityCas(&single, 0, 0, next).IsAborted());

  std::mutex mu;
  int version = 0;
  auto current = first;
  auto attempt = [&](uint64_t boot) {
    auto candidate = next;
    candidate.main_boot_inc = boot;
    std::lock_guard lock(mu);
    if (CheckMainAuthorityCas(&current, version, 0, candidate).ok()) {
      current = candidate;
      ++version;
    }
  };
  std::thread a(attempt, 42), b(attempt, 43);
  a.join();
  b.join();
  ASSERT_EQ(version, 1);
  EXPECT_EQ(current.state, MainAuthorityState::kRecovering);
  EXPECT_TRUE(CheckMainAuthorityCas(&current, 1, 1, next).IsAborted());
  auto finish = current;
  finish.state = MainAuthorityState::kReady;
  ASSERT_TRUE(CheckMainAuthorityCas(&current, 1, 1, finish).ok());
  EXPECT_TRUE(CheckMainAuthorityCas(&current, 1, 0, finish).IsAborted());
  auto wrong = finish;
  wrong.main_boot_inc++;
  EXPECT_TRUE(CheckMainAuthorityCas(&current, 1, 1, wrong).IsAborted());
  wrong = finish;
  wrong.main_node_id++;
  EXPECT_TRUE(CheckMainAuthorityCas(&current, 1, 1, wrong).IsAborted());
  auto update = finish;
  ++update.membership_epoch;
  update.ordered_live_compute_nodes = {9, 3};
  EXPECT_TRUE(CheckMainAuthorityCas(&finish, 2, 2, update).ok());
  EXPECT_TRUE(CheckMainAuthorityCas(&finish, 2, 2, first).IsAborted());
}

TEST(CompactionAuthorityTest, DurableBatchesBeforeGrantAndIdBounds) {
  AuthorityHarness h;
  auto* authority = h.authority();
  bool fail = true;
  std::vector<uint64_t> jobs, files;
  authority->SetHighWaterPersister([&](uint64_t file, uint64_t job) {
    if (fail) return Status::IOError("unavailable");
    if (file) {
      EXPECT_EQ(file, h.issuer()->next() + 4096);
      files.push_back(file);
    }
    if (job) jobs.push_back(job);
    return Status::OK();
  });
  FileNumberRange range;
  EXPECT_FALSE(authority->LeaseFileNumbers(1, 1, {3, 7}, &range).ok());
  EXPECT_FALSE(range.valid());
  auto req = MakeRequest(0);
  EXPECT_FALSE(authority->TryReserveInMemory(&req).ok());
  EXPECT_EQ(req.job_id, 0u);
  fail = false;
  ASSERT_TRUE(authority->LeaseFileNumbers(1, 1, {3, 7}, &range).ok());
  EXPECT_EQ(range.start, 2u);
  EXPECT_EQ(files, std::vector<uint64_t>{4098});
  for (uint64_t id = 1; id <= 1025; ++id) {
    req = MakeRequest(0);
    ASSERT_TRUE(authority->TryReserveInMemory(&req).ok());
    ASSERT_EQ(req.job_id, id);
    ASSERT_LT(id, jobs.back());
    ASSERT_TRUE(h.table()->Release(id, 1, false).ok());
  }
  EXPECT_EQ(jobs, (std::vector<uint64_t>{1025, 2049}));
  req = MakeRequest(0);
  req.attempt = 65536;
  EXPECT_TRUE(authority->TryReserveInMemory(&req).IsInvalidArgument());
  authority->SetNextJobId(kJobIdLimit - 1);
  req = MakeRequest(0);
  ASSERT_TRUE(authority->TryReserveInMemory(&req).ok());
  EXPECT_EQ(req.job_id, kJobIdLimit - 1);
  EXPECT_EQ(jobs.back(), kJobIdLimit);
  req = MakeRequest(0);
  EXPECT_FALSE(authority->TryReserveInMemory(&req).ok());
  EXPECT_EQ(ComputeSafeFileNumberFloor(9, 2, 3, 4), 9u);
  EXPECT_EQ(ComputeSafeFileNumberFloor(1, 9, 3, 4), 9u);
  EXPECT_EQ(ComputeSafeFileNumberFloor(1, 2, 9, 4), 10u);
  EXPECT_EQ(ComputeSafeFileNumberFloor(1, 2, 3, 9), 9u);
  EXPECT_EQ(ComputeSafeFileNumberFloor(1, 2, UINT64_MAX, 9), UINT64_MAX);
}

TEST(CompactionAuthorityTest, ReserveRejectsStaleAuthorityEpoch) {
  AuthorityHarness harness;
  harness.authority()->SetEpoch({1, 9});
  ReserveRequest req = MakeRequest(40);
  req.epoch = 8;
  req.membership_epoch = 1;
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
  EXPECT_TRUE(harness.Reserve(&req).IsInvalidArgument());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
  std::vector<std::pair<uint64_t, ReservationState>> states;
  ASSERT_TRUE(harness.ledger()->Recover(&states).ok());
  EXPECT_TRUE(states.empty());
}

TEST(CompactionAuthorityTest, ReserveRejectsStaleMembershipEpoch) {
  AuthorityHarness harness;
  harness.authority()->SetMembershipEpoch(4);
  ReserveRequest req = MakeRequest(41);
  req.epoch = 1;
  req.membership_epoch = 3;
  EXPECT_TRUE(harness.Reserve(&req).IsInvalidArgument());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
}

TEST(CompactionAuthorityTest, CurrentEpochStillWorks) {
  AuthorityHarness harness;
  harness.authority()->SetEpoch({2, 5});
  harness.authority()->SetMembershipEpoch(5);
  ReserveRequest req = MakeRequest(43);
  req.epoch = 5;
  req.membership_epoch = 5;
  ASSERT_TRUE(harness.Reserve(&req).ok());
  ASSERT_TRUE(
      harness.authority()->CheckCommit(req.job_id, req.attempt, 5, 5).ok());
  ASSERT_TRUE(harness.authority()
                  ->PersistAndReleaseJob(req.job_id, req.attempt, false,
                                         kInvalidPlannerShard, Slice(), false,
                                         {})
                  .ok());
  EXPECT_EQ(harness.table()->ReservedJobCount(), 0);
}

TEST(CompactionAuthorityTest, GlobalProtectionDrainsOnlyBottomAndOutlivesDag) {
  using namespace std::chrono_literals;
  AuthorityHarness harness;
  auto* authority = harness.authority();
  auto reserve = [&](uint64_t id, int level, bool intra,
                     const std::string& key) {
    auto request = MakeRequest(id);
    request.source_level = level;
    request.is_l0_intra = intra;
    request.source_write = {key, key, level, false, intra};
    EXPECT_TRUE(authority->TryReserveInMemory(&request).ok());
    return request.window;
  };
  reserve(1, 0, true, "a");
  for (int level = 0; level <= kBottomOutputInputLevel; ++level) {
    reserve(10 + level, level, false, "b");
  }
  std::vector<CompactionAttempt> drain;
  ASSERT_TRUE(authority->BeginProtection(0, &drain).ok());
  ASSERT_EQ(drain, (std::vector<CompactionAttempt>{{15, 1}}));
  EXPECT_TRUE(reserve(20, 0, true, "a").preserve_tombstones);
  std::promise<void> started;
  auto joined = std::async(std::launch::async, [&] {
    std::vector<CompactionAttempt> other;
    started.set_value();
    auto status = authority->BeginProtection(7, &other);
    EXPECT_TRUE(other.empty());
    return status;
  });
  started.get_future().wait();
  EXPECT_EQ(joined.wait_for(20ms), std::future_status::timeout);
  EXPECT_TRUE(harness.table()->Release(15, 1, false).ok());
  authority->CompleteProtectionDrain(Status::OK());
  ASSERT_TRUE(joined.get().ok());
  ASSERT_TRUE(harness.table()->Release(10, 1, false).ok());
  EXPECT_TRUE(reserve(21, 0, false, "b").preserve_tombstones);
  for (int level = 0; level <= kBottomOutputInputLevel; ++level) {
    const auto window = reserve(30 + level, level, false, "z");
    EXPECT_TRUE(window.preserve_tombstones);
    EXPECT_EQ(window.window_min_cutoff, 0u);
  }
  ASSERT_TRUE(authority->BeginProtection(7, &drain).ok());
  EXPECT_TRUE(drain.empty());
  authority->EndProtection(0);
  authority->EndProtection(0);
  const auto intra = reserve(40, 0, true, "a");
  EXPECT_TRUE(intra.preserve_tombstones);
  EXPECT_EQ(intra.window_min_cutoff, 0u);
  authority->EndProtection(7);
  EXPECT_FALSE(reserve(41, 1, false, "c").preserve_tombstones);
}

TEST(CompactionAuthorityTest, FailedProtectionDrainRequiresFreshBottomDrain) {
  AuthorityHarness harness;
  auto* authority = harness.authority();
  auto bottom = MakeRequest(80);
  bottom.source_level = bottom.source_write.level = kBottomOutputInputLevel;
  ASSERT_TRUE(authority->TryReserveInMemory(&bottom).ok());
  std::vector<CompactionAttempt> drain;
  for (const auto token : {1u, 2u}) {
    ASSERT_TRUE(authority->BeginProtection(token, &drain).ok());
    ASSERT_EQ(drain, (std::vector<CompactionAttempt>{{80, 1}}));
    authority->CompleteProtectionDrain(Status::Aborted("interrupted"));
  }
  auto next = MakeRequest(81);
  ASSERT_TRUE(authority->TryReserveInMemory(&next).ok());
  EXPECT_FALSE(next.window.preserve_tombstones);
}

TEST(CompactionPlanDigest, EncodeStableAndEqual) {
  CompactionPlanDigest a;
  a.input_files = {3, 1, 2};
  a.ordered_boundaries = {"user_001", "user_002"};
  a.reuse_block_ids = {10, 20};
  a.subtask_count = 3;
  std::string e1 = EncodePlanDigest(a);
  std::string e2 = EncodePlanDigest(a);
  EXPECT_EQ(e1, e2);

  CompactionPlanDigest b = a;
  EXPECT_TRUE(PlanDigestEqual(a, b));
  b.input_files[0] = 99;
  EXPECT_FALSE(PlanDigestEqual(a, b));
  b = a;
  b.ordered_boundaries[0] = "user_003";
  EXPECT_FALSE(PlanDigestEqual(a, b));
  b = a;
  b.reuse_block_ids[0] = 11;
  EXPECT_FALSE(PlanDigestEqual(a, b));
  b = a;
  b.subtask_count = 4;
  EXPECT_FALSE(PlanDigestEqual(a, b));
  // Binary-safety: internal keys carry NUL/newline trailer bytes; the
  // encoded digest must stay a single clean printable line.
  CompactionPlanDigest bin = a;
  bin.ordered_boundaries = {
      std::string("Puser1\x01\xba\x13\x00\x00\x00\x00\x00"),
      std::string("Puser2\x01\x0a\x00\x00\x00\x00\x00")};
  std::string be = EncodePlanDigest(bin);
  EXPECT_EQ(be.find('\n'), std::string::npos);
  EXPECT_EQ(be.find('\0'), std::string::npos);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
