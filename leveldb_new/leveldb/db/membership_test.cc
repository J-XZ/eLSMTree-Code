#include "db/membership.h"

#include "db/planner_shard.h"
#include "gtest/gtest.h"

namespace leveldb {
namespace {

TEST(MembershipTest, DigestStableAcrossInputOrder) {
  ClusterMembership a;
  ClusterMembership b;
  ASSERT_TRUE(BuildMembership({2, 0, 1}, 0, 3, 7, &a).ok());
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 0, 3, 7, &b).ok());
  EXPECT_EQ(a.capability_digest, b.capability_digest);
  EXPECT_EQ(a.ordered_compute_node_ids, (std::vector<uint32_t>{0, 1, 2}));
  EXPECT_EQ(a.capability_digest, "v1 nodes=0,1,2 main=0 shards=64 owners=3");
  EXPECT_EQ(kPlannerShardCount, 64u);
}

TEST(MembershipTest, DigestChangesWithMember) {
  ClusterMembership base;
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 0, 3, 1, &base).ok());

  ClusterMembership extra;
  ASSERT_TRUE(BuildMembership({0, 1, 2, 4}, 0, 3, 1, &extra).ok());
  EXPECT_NE(base.capability_digest, extra.capability_digest);

  ClusterMembership other_main;
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 1, 3, 1, &other_main).ok());
  EXPECT_NE(base.capability_digest, other_main.capability_digest);

  ClusterMembership other_owners;
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 0, 1, 1, &other_owners).ok());
  EXPECT_NE(base.capability_digest, other_owners.capability_digest);
}

TEST(MembershipTest, RejectsDuplicateOrMissingMain) {
  ClusterMembership out;
  EXPECT_TRUE(BuildMembership({0, 1, 1}, 0, 1, 1, &out).IsInvalidArgument());
  EXPECT_TRUE(BuildMembership({0, 1, 2}, 9, 1, 1, &out).IsInvalidArgument());
  EXPECT_TRUE(BuildMembership({}, 0, 1, 1, &out).IsInvalidArgument());
}

TEST(MembershipTest, EqualityRequiresEpoch) {
  ClusterMembership a;
  ClusterMembership b;
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 0, 3, 1, &a).ok());
  ASSERT_TRUE(BuildMembership({0, 1, 2}, 0, 3, 2, &b).ok());
  EXPECT_EQ(a.capability_digest, b.capability_digest);
  EXPECT_FALSE(a == b);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
