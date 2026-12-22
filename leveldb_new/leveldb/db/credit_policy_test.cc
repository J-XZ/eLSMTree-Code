#include "db/credit_policy.h"

#include "db/compaction_reservation.h"
#include "distributed_env_util/const_value.h"
#include "gtest/gtest.h"

namespace leveldb {
namespace {

CreditSnapshot Snap(uint32_t node, uint32_t inflight, uint64_t recv_at_ms) {
  CreditSnapshot s;
  s.node_id = node;
  s.inflight_jobs = inflight;
  s.recv_at_ms = recv_at_ms;
  return s;
}

TEST(CreditPolicyTest, NoYieldWhenBelowLimit) {
  const uint32_t cap =
      static_cast<uint32_t>(config::kMaxQueuedOrRunningCompaction);
  const std::vector<uint32_t> owners = {0, 1, 2};
  std::unordered_map<uint32_t, CreditSnapshot> snaps;
  snaps[0] = Snap(0, 0, 1000);
  snaps[1] = Snap(1, 0, 1000);
  snaps[2] = Snap(2, 0, 1000);
  EXPECT_EQ(
      DecideYield(0, owners, snaps, 0, 1000, kReservationHeartbeatMs, cap), 0u);
}

TEST(CreditPolicyTest, NoYieldWhenNobodyIdle) {
  const uint32_t cap =
      static_cast<uint32_t>(config::kMaxQueuedOrRunningCompaction);
  const std::vector<uint32_t> owners = {0, 1, 2};
  std::unordered_map<uint32_t, CreditSnapshot> snaps;
  snaps[0] = Snap(0, cap, 1000);
  snaps[1] = Snap(1, 1, 1000);
  snaps[2] = Snap(2, cap, 1000);
  EXPECT_EQ(
      DecideYield(cap, owners, snaps, 0, 1000, kReservationHeartbeatMs, cap),
      0u);
}

TEST(CreditPolicyTest, NoYieldOnStaleCredit) {
  const uint32_t cap =
      static_cast<uint32_t>(config::kMaxQueuedOrRunningCompaction);
  const std::vector<uint32_t> owners = {0, 1};
  std::unordered_map<uint32_t, CreditSnapshot> snaps;
  snaps[0] = Snap(0, cap, 10000);
  snaps[1] = Snap(1, 0, 10000 - 2 * kReservationHeartbeatMs - 1);
  EXPECT_EQ(
      DecideYield(cap, owners, snaps, 0, 10000, kReservationHeartbeatMs, cap),
      0u);
}

TEST(CreditPolicyTest, YieldsToIdlePeer) {
  const uint32_t cap =
      static_cast<uint32_t>(config::kMaxQueuedOrRunningCompaction);
  const std::vector<uint32_t> owners = {0, 1, 2};
  std::unordered_map<uint32_t, CreditSnapshot> snaps;
  snaps[0] = Snap(0, cap, 1000);
  snaps[1] = Snap(1, 1, 1000);
  snaps[2] = Snap(2, 0, 1000);
  EXPECT_EQ(
      DecideYield(cap, owners, snaps, 0, 1000, kReservationHeartbeatMs, cap),
      2u);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
