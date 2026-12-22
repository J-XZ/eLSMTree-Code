#include "db/replica_publish_state.h"

#include "gtest/gtest.h"

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

namespace leveldb {

TEST(ReplicaPublishState, EnforcesThreeOrderedTransitions) {
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(1, 7, 1, {10, 11}));
  EXPECT_FALSE(state.MarkInstalled(1));
  EXPECT_EQ(state.ReportFile(1, 7, 1, 10, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  EXPECT_EQ(state.State(1), EditPublishState::kRpcReceived);
  EXPECT_EQ(state.ReportFile(1, 7, 1, 11, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  EXPECT_EQ(state.State(1), EditPublishState::kFileReady);
  EXPECT_TRUE(state.MarkInstalled(1));
  EXPECT_EQ(state.State(1), EditPublishState::kVersionInstalled);
}

TEST(ReplicaPublishState, OutOfOrderReadyDoesNotSkipEarlierEdit) {
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(1, 3, 1, {101}));
  ASSERT_TRUE(state.Begin(2, 3, 2, {201, 202}));
  EXPECT_EQ(state.ReportFile(2, 3, 2, 201, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  EXPECT_EQ(state.ReportFile(2, 3, 2, 202, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  uint64_t watermark = 0;
  auto install_contiguous = [&] {
    while (state.CanInstall(watermark + 1)) {
      ASSERT_TRUE(state.MarkInstalled(++watermark));
    }
  };
  install_contiguous();
  EXPECT_EQ(watermark, 0u);
  EXPECT_EQ(state.ReportFile(1, 3, 1, 101, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  install_contiguous();
  EXPECT_EQ(watermark, 2u);
}

TEST(ReplicaPublishState, DuplicateAndStaleReportsAreClassified) {
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(4, 9, 12, {40}));
  EXPECT_EQ(state.ReportFile(4, 8, 12, 40, true),
            ReplicaPublishStateMachine::Report::kRejected);
  EXPECT_EQ(state.ReportFile(4, 9, 11, 40, true),
            ReplicaPublishStateMachine::Report::kRejected);
  EXPECT_EQ(state.ReportFile(4, 9, 12, 40, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  EXPECT_EQ(state.ReportFile(4, 9, 12, 40, true),
            ReplicaPublishStateMachine::Report::kDuplicate);
}

TEST(ReplicaPublishState, PartialFailureFailsClosedAndKeepsReadyEvidence) {
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(5, 2, 3, {50, 51}));
  EXPECT_EQ(state.ReportFile(5, 2, 3, 50, true),
            ReplicaPublishStateMachine::Report::kAccepted);
  EXPECT_EQ(state.ReportFile(5, 2, 3, 51, false),
            ReplicaPublishStateMachine::Report::kFailed);
  EXPECT_TRUE(state.Failed(5));
  EXPECT_FALSE(state.CanInstall(5));
  EXPECT_FALSE(state.MarkInstalled(5));
  EXPECT_EQ(state.ReadyFiles(5).count(50), 1u);
}

TEST(ReplicaPublishState, RetryKeepsReadyFilesAndRejectsObsoleteReports) {
  using Report = ReplicaPublishStateMachine::Report;
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(5, 2, 3, {50, 51}));
  EXPECT_EQ(state.ReportFile(5, 2, 3, 50, true), Report::kAccepted);
  EXPECT_EQ(state.ReportFile(5, 2, 3, 51, false), Report::kFailed);
  EXPECT_FALSE(state.RetryAttempt(5, 3, 4, {51}));
  EXPECT_FALSE(state.RetryAttempt(5, 2, 3, {51}));
  ASSERT_TRUE(state.RetryAttempt(5, 2, 4, {51}));
  EXPECT_EQ(state.ReadyFiles(5), (std::set<uint64_t>{50}));
  EXPECT_EQ(state.ReportFile(5, 2, 3, 51, true), Report::kRejected);
  EXPECT_EQ(state.ReportFile(5, 1, 4, 51, true), Report::kRejected);
  EXPECT_FALSE(state.CanInstall(5));
  EXPECT_EQ(state.ReportFile(5, 2, 4, 51, true), Report::kAccepted);
  ASSERT_TRUE(state.MarkInstalled(5));
  EXPECT_FALSE(state.RetryAttempt(5, 2, 5, {51}));
  EXPECT_FALSE(state.Abandon(5, 2));
  ASSERT_TRUE(state.Begin(6, 2, 5, {60}));
  EXPECT_TRUE(state.Abandon(6, 2));
  EXPECT_EQ(state.ReportFile(6, 2, 5, 60, true), Report::kRejected);
}

TEST(ReplicaPublishState, NoCopyEditsAreImmediatelyFileReady) {
  ReplicaPublishStateMachine state;
  ASSERT_TRUE(state.Begin(6, 2, 1, {}));
  EXPECT_EQ(state.State(6), EditPublishState::kFileReady);
}

}  // namespace leveldb
