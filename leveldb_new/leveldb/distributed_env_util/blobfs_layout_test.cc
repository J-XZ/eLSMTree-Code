#include "distributed_env_util/blobfs_layout.h"
#include "distributed_env_util/blobfs_subvolume.h"

#include "gtest/gtest.h"

#include <cstdint>
#include <map>
#include <string>
#include <vector>

namespace spdk_env {
namespace {

using Groups = std::vector<std::vector<std::string>>;

std::map<std::string, BlobfsParentGeometry> Geometry(const Groups& groups,
                                                     uint32_t block_len,
                                                     uint64_t block_count) {
  std::map<std::string, BlobfsParentGeometry> geometry;
  for (const auto& group : groups) {
    for (const auto& name : group) {
      geometry[name] = BlobfsParentGeometry{block_len, block_count};
    }
  }
  return geometry;
}

Groups ThreeReplicaPools() { return {{"Node3n1"}, {"Node4n1"}, {"Node5n1"}}; }

Groups TwoDiskPool() { return {{"Node3n1", "Node4n1"}}; }

constexpr uint32_t kRealBlockLen = 512;
constexpr uint64_t kRealBlockCount = 1515005200;
constexpr uint64_t kRealPartBlocks = 504999936;
constexpr uint64_t kRealTailBlocks = 5392;

bool SameLayout(const BlobfsLayout& left, const BlobfsLayout& right) {
  if (left.partition_count != right.partition_count ||
      left.cluster_bytes != right.cluster_bytes ||
      left.pools.size() != right.pools.size()) {
    return false;
  }
  for (size_t i = 0; i < left.pools.size(); ++i) {
    if (left.pools[i].members.size() != right.pools[i].members.size()) {
      return false;
    }
    for (size_t j = 0; j < left.pools[i].members.size(); ++j) {
      const auto& a = left.pools[i].members[j];
      const auto& b = right.pools[i].members[j];
      if (a.bdev != b.bdev || a.block_len != b.block_len ||
          a.block_count != b.block_count || a.part_blocks != b.part_blocks ||
          a.tail_blocks != b.tail_blocks) {
        return false;
      }
    }
  }
  return true;
}

void ExpectRealGeometry(const BlobfsLayout& layout, size_t pool_count,
                        size_t members_per_pool) {
  ASSERT_EQ(layout.partition_count, 3U);
  ASSERT_EQ(layout.cluster_bytes, kBlobfsLayoutClusterBytes);
  ASSERT_EQ(layout.pools.size(), pool_count);
  for (const auto& pool : layout.pools) {
    ASSERT_EQ(pool.members.size(), members_per_pool);
    for (const auto& member : pool.members) {
      EXPECT_EQ(member.block_len, kRealBlockLen);
      EXPECT_EQ(member.block_count, kRealBlockCount);
      EXPECT_EQ(member.part_blocks, kRealPartBlocks);
      EXPECT_EQ(member.tail_blocks, kRealTailBlocks);
    }
  }
}

}  // namespace

TEST(BlobfsLayoutTest, LargeBinaryPathUsesLastDelimiterAndCanonicalNumbers) {
  const auto parsed = ParseLargeBinaryPath("/c12/LocalL2LL10");
  ASSERT_TRUE(parsed);
  EXPECT_EQ(12u, parsed->slot);
  EXPECT_EQ("LocalL2L", parsed->bdev);
  EXPECT_EQ(10u, parsed->index);
  EXPECT_TRUE(ParseLargeBinaryPath("/c0/diskL0"));
  for (const auto* bad :
       {"/b0/diskL1", "/c/diskL1", "/c01/diskL1", "/c0/L1", "/c0/disk/L1",
        "/c0/disk", "/c0/diskL", "/c0/diskL01", "/c0/diskL1x", "/c0/diskL-1",
        "/c0/diskL18446744073709551616"}) {
    EXPECT_FALSE(ParseLargeBinaryPath(bad)) << bad;
  }
}

TEST(BlobfsLayoutTest, ThreeReplicaProfileGeometry) {
  const auto groups = ThreeReplicaPools();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  ExpectRealGeometry(layout, 3, 1);
}

TEST(BlobfsLayoutTest, SinglePoolTwoDiskGeometry) {
  const auto groups = TwoDiskPool();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  ExpectRealGeometry(layout, 1, 2);
}

TEST(BlobfsLayoutTest, CanonicalEncodingRoundTrip) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  EXPECT_EQ(encoded,
            "version=2\n"
            "partition_count=2\n"
            "cluster_bytes=1048576\n"
            "pool_count=1\n"
            "pool=0 members=1\n"
            "member=Node7n1 block_len=512 block_count=4096 part_blocks=2048 "
            "tail_blocks=0\n");
  BlobfsLayout decoded;
  ASSERT_TRUE(DecodeBlobfsLayoutV2(encoded, &decoded, &error)) << error;
  EXPECT_TRUE(SameLayout(layout, decoded));
}

TEST(BlobfsLayoutTest, RealProfilesRoundTrip) {
  for (const auto& groups : {ThreeReplicaPools(), TwoDiskPool()}) {
    BlobfsLayout layout;
    std::string error;
    ASSERT_TRUE(BuildBlobfsLayoutV2(
        3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
        &error))
        << error;
    std::string encoded;
    ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
    BlobfsLayout decoded;
    ASSERT_TRUE(DecodeBlobfsLayoutV2(encoded, &decoded, &error)) << error;
    EXPECT_TRUE(SameLayout(layout, decoded));
  }
}

TEST(BlobfsLayoutTest, RejectsNonPositiveSubvolume) {
  const Groups groups = {{"Node3n1"}};
  BlobfsLayout layout;
  std::string error;
  EXPECT_FALSE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 1024),
                                   &layout, &error));
  EXPECT_NE(error.find("zero-size"), std::string::npos);
}

TEST(BlobfsLayoutTest, RejectsZeroBlockLength) {
  const Groups groups = {{"Node3n1"}};
  BlobfsLayout layout;
  std::string error;
  EXPECT_FALSE(BuildBlobfsLayoutV2(
      1, groups, Geometry(groups, 0, kRealBlockCount), &layout, &error));
}

TEST(BlobfsLayoutTest, RejectsPartitionCountMismatch) {
  const auto groups = ThreeReplicaPools();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  EXPECT_FALSE(BlobfsLayoutMatchesConfigV2(layout, 4, groups, &error));
  EXPECT_NE(error.find("partition_count"), std::string::npos);
}

TEST(BlobfsLayoutTest, RejectsPoolOrderMismatch) {
  const auto groups = ThreeReplicaPools();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  const Groups reordered = {{"Node4n1"}, {"Node3n1"}, {"Node5n1"}};
  EXPECT_FALSE(BlobfsLayoutMatchesConfigV2(layout, 3, reordered, &error));

  const auto single_pool = TwoDiskPool();
  BlobfsLayout single_layout;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, single_pool, Geometry(single_pool, kRealBlockLen, kRealBlockCount),
      &single_layout, &error))
      << error;
  const Groups members_reordered = {{"Node4n1", "Node3n1"}};
  EXPECT_FALSE(
      BlobfsLayoutMatchesConfigV2(single_layout, 3, members_reordered, &error));
}

TEST(BlobfsLayoutTest, MatchesOnlyPresentParents) {
  const auto groups = ThreeReplicaPools();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  const std::map<std::string, BlobfsParentGeometry> present = {
      {"Node3n1", {kRealBlockLen, kRealBlockCount}}};
  EXPECT_TRUE(BlobfsLayoutMatchesGeometryV2(layout, present, &error));

  const std::map<std::string, BlobfsParentGeometry> changed = {
      {"Node3n1", {kRealBlockLen, kRealBlockCount - 1}}};
  EXPECT_FALSE(BlobfsLayoutMatchesGeometryV2(layout, changed, &error));

  const std::map<std::string, BlobfsParentGeometry> changed_len = {
      {"Node3n1", {1024, kRealBlockCount}}};
  EXPECT_FALSE(BlobfsLayoutMatchesGeometryV2(layout, changed_len, &error));
}

TEST(BlobfsLayoutTest, RejectsUnknownPresentParent) {
  const auto groups = ThreeReplicaPools();
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(
      3, groups, Geometry(groups, kRealBlockLen, kRealBlockCount), &layout,
      &error))
      << error;
  const std::map<std::string, BlobfsParentGeometry> unknown = {
      {"Node9n1", {kRealBlockLen, kRealBlockCount}}};
  EXPECT_FALSE(BlobfsLayoutMatchesGeometryV2(layout, unknown, &error));
  EXPECT_NE(error.find("not in layout"), std::string::npos);
}

TEST(BlobfsLayoutTest, RejectsTruncatedRecord) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  encoded.resize(encoded.size() / 2);
  BlobfsLayout decoded;
  EXPECT_FALSE(DecodeBlobfsLayoutV2(encoded, &decoded, &error));
}

TEST(BlobfsLayoutTest, RejectsTrailingData) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  encoded += "extra=1\n";
  BlobfsLayout decoded;
  EXPECT_FALSE(DecodeBlobfsLayoutV2(encoded, &decoded, &error));
}

TEST(BlobfsLayoutTest, RejectsNonCanonicalNumber) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  encoded.replace(encoded.find("partition_count=2"),
                  std::string("partition_count=2").size(),
                  "partition_count=02");
  BlobfsLayout decoded;
  EXPECT_FALSE(DecodeBlobfsLayoutV2(encoded, &decoded, &error));
}

TEST(BlobfsLayoutTest, RejectsDuplicateMember) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  encoded.replace(encoded.find("pool_count=1"),
                  std::string("pool_count=1").size(), "pool_count=2");
  encoded += "pool=1 members=1\n";
  encoded +=
      "member=Node7n1 block_len=512 block_count=4096 part_blocks=2048 "
      "tail_blocks=0\n";
  BlobfsLayout decoded;
  EXPECT_FALSE(DecodeBlobfsLayoutV2(encoded, &decoded, &error));
}

TEST(BlobfsLayoutTest, ResolvesParentLbaToPartition) {
  const BlobfsLayoutMember member{"Node7n1", 512, 8192, 4096, 0};
  uint32_t partition = 0;
  EXPECT_TRUE(BlobfsPartitionFromParentLba(member, 2, 0, &partition));
  EXPECT_EQ(partition, 0u);
  EXPECT_TRUE(BlobfsPartitionFromParentLba(member, 2, 2048, &partition));
  EXPECT_EQ(partition, 0u);
  EXPECT_TRUE(BlobfsPartitionFromParentLba(member, 2, 4096, &partition));
  EXPECT_EQ(partition, 1u);
  EXPECT_TRUE(BlobfsPartitionFromParentLba(member, 2, 6144, &partition));
  EXPECT_EQ(partition, 1u);
  EXPECT_FALSE(BlobfsPartitionFromParentLba(member, 2, 8192, &partition));
  EXPECT_FALSE(BlobfsPartitionFromParentLba(member, 2, 2047, &partition));
  EXPECT_FALSE(BlobfsPartitionFromParentLba(member, 2, 4097, &partition));
  EXPECT_FALSE(BlobfsPartitionFromParentLba(member, 2, 0, nullptr));
  EXPECT_FALSE(BlobfsPartitionFromParentLba(member, 0, 0, &partition));
  const BlobfsLayoutMember tiny{"Node7n1", 512, 2048, 1024, 0};
  EXPECT_FALSE(BlobfsPartitionFromParentLba(tiny, 2, 0, &partition));
  const BlobfsLayoutMember overflow{"Node7n1", 512, 0, UINT64_MAX / 2 + 1, 0};
  EXPECT_FALSE(BlobfsPartitionFromParentLba(overflow, 2, 0, &partition));
}

TEST(BlobfsLayoutTest, ListsMemberSubvolumes) {
  const BlobfsLayoutMember member{"Node7n1", 512, 12288, 4096, 0};
  std::vector<BlobfsSubvolume> subvolumes;
  std::string error;
  ASSERT_TRUE(ListBlobfsMemberSubvolumes(member, 3, &subvolumes, &error))
      << error;
  ASSERT_EQ(subvolumes.size(), 3u);
  for (uint32_t i = 0; i < 3; ++i) {
    EXPECT_EQ(subvolumes[i].parent, "Node7n1");
    EXPECT_EQ(subvolumes[i].bdev, "Node7n1p" + std::to_string(i));
    EXPECT_EQ(subvolumes[i].index, i);
    EXPECT_EQ(subvolumes[i].block_len, 512u);
    EXPECT_EQ(subvolumes[i].offset_blocks, static_cast<uint64_t>(i) * 4096);
    EXPECT_EQ(subvolumes[i].num_blocks, 4096u);
  }
  EXPECT_FALSE(ListBlobfsMemberSubvolumes(member, 0, &subvolumes, &error));
  EXPECT_FALSE(ListBlobfsMemberSubvolumes(member, 3, nullptr, &error));
}

TEST(BlobfsLayoutTest, RejectsTamperedPartBlocks) {
  const Groups groups = {{"Node7n1"}};
  BlobfsLayout layout;
  std::string error;
  ASSERT_TRUE(BuildBlobfsLayoutV2(2, groups, Geometry(groups, 512, 4096),
                                  &layout, &error))
      << error;
  std::string encoded;
  ASSERT_TRUE(EncodeBlobfsLayoutV2(layout, &encoded, &error)) << error;
  encoded.replace(encoded.find("part_blocks=2048"),
                  std::string("part_blocks=2048").size(), "part_blocks=2047");
  BlobfsLayout decoded;
  EXPECT_FALSE(DecodeBlobfsLayoutV2(encoded, &decoded, &error));
}

}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
