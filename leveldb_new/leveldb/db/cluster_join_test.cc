#include "db/cluster_join.h"

#include "gtest/gtest.h"
#include "leveldb/options.h"
#include "leveldb/status.h"

namespace leveldb {
namespace {

TEST(JoinRosterTest, DuplicateIdentityCountsOnce) {
  JoinRoster roster;
  JoinId id{kClient, 0, 7, kJoinRecovered};
  roster.Register(id);
  roster.Register(id);
  EXPECT_EQ(1u, roster.Count(kClient, kJoinRecovered));
  EXPECT_TRUE(roster.HasAll(kClient, kJoinRecovered, 1));
  EXPECT_FALSE(roster.HasAll(kClient, kJoinRecovered, 2));
}

TEST(JoinRosterTest, DistinctNodesAreRequired) {
  JoinRoster roster;
  roster.Register(JoinId{kClient, 0, 1, kJoinRecovered});
  EXPECT_FALSE(roster.HasAll(kClient, kJoinRecovered, 2));
  roster.Register(JoinId{kClient, 1, 1, kJoinRecovered});
  EXPECT_TRUE(roster.HasAll(kClient, kJoinRecovered, 2));
}

TEST(JoinRosterTest, RecoveredAndPeerPhasesAreIndependent) {
  JoinRoster roster;
  roster.Register(JoinId{kClient, 0, 1, kJoinRecovered});
  EXPECT_FALSE(roster.HasAll(kClient, kJoinPeersBound, 1));
  roster.Register(JoinId{kClient, 0, 1, kJoinPeersBound});
  EXPECT_TRUE(roster.HasAll(kClient, kJoinRecovered, 1));
  EXPECT_TRUE(roster.HasAll(kClient, kJoinPeersBound, 1));
}

TEST(JoinRosterTest, NewBootEpochReplacesSameNode) {
  JoinRoster roster;
  roster.Register(JoinId{kClient, 0, 11, kJoinRecovered});
  roster.Register(JoinId{kClient, 0, 12, kJoinRecovered});
  EXPECT_EQ(1u, roster.Count(kClient, kJoinRecovered));
}

TEST(JoinRosterTest, ContainsIsPerNodeNotCount) {
  JoinRoster roster;
  roster.Register(JoinId{kClient, 1, 1, kJoinRecovered});
  roster.Register(JoinId{kClient, 2, 1, kJoinRecovered});
  EXPECT_TRUE(roster.HasAll(kClient, kJoinRecovered, 2));
  EXPECT_FALSE(roster.Contains(kClient, 0, kJoinRecovered));
  roster.Register(JoinId{kClient, 0, 1, kJoinRecovered});
  EXPECT_TRUE(roster.Contains(kClient, 0, kJoinRecovered));
  EXPECT_TRUE(roster.HasAll(kClient, kJoinRecovered, 3));
}

TEST(ReleaseOpenObjectIfErrorTest, DeletesOnErrorAndStopsUse) {
  auto* obj = new int(3);
  int* released = ReleaseOpenObjectIfError(Status::IOError("recover"), obj);
  EXPECT_EQ(nullptr, released);
}

TEST(ReleaseOpenObjectIfErrorTest, KeepsObjectOnOk) {
  auto* obj = new int(4);
  int* kept = ReleaseOpenObjectIfError(Status::OK(), obj);
  ASSERT_EQ(obj, kept);
  EXPECT_EQ(4, *kept);
  delete kept;
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
