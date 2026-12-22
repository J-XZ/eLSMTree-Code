#include "distributed_env_util/storage_node_manager.h"

#include "gtest/gtest.h"

#include <cerrno>
#include <cstdint>
#include <vector>

namespace spdk_env {

namespace {

BlobfsSubvolume Range(uint32_t block_len, uint64_t offset_blocks,
                      uint64_t num_blocks) {
  BlobfsSubvolume subvolume;
  subvolume.parent = "Base";
  subvolume.bdev = "Basep1";
  subvolume.index = 1;
  subvolume.block_len = block_len;
  subvolume.offset_blocks = offset_blocks;
  subvolume.num_blocks = num_blocks;
  return subvolume;
}

TEST(StorageNodeManagerTest, ConvertsClustersToParentCoordinates) {
  const BlobfsSubvolume subvolume = Range(512, 10240, 10240);
  const std::vector<uint64_t> child = {0, 2048, 4096};
  std::vector<uint64_t> parent;
  ASSERT_EQ(ConvertBlobfsClustersToParent(child, subvolume, &parent), 0);
  EXPECT_EQ(parent, (std::vector<uint64_t>{10240, 12288, 14336}));
}

TEST(StorageNodeManagerTest, PreservesEmptyAndOrder) {
  const BlobfsSubvolume subvolume = Range(512, 10240, 10240);
  std::vector<uint64_t> parent;
  ASSERT_EQ(ConvertBlobfsClustersToParent({}, subvolume, &parent), 0);
  EXPECT_TRUE(parent.empty());

  const std::vector<uint64_t> child = {4096, 0, 2048};
  ASSERT_EQ(ConvertBlobfsClustersToParent(child, subvolume, &parent), 0);
  EXPECT_EQ(parent, (std::vector<uint64_t>{14336, 10240, 12288}));
}

TEST(StorageNodeManagerTest, RejectsUnalignedCluster) {
  const BlobfsSubvolume subvolume = Range(512, 10240, 10240);
  std::vector<uint64_t> parent = {1};
  EXPECT_EQ(ConvertBlobfsClustersToParent({1}, subvolume, &parent), -ERANGE);
  EXPECT_TRUE(parent.empty());
}

TEST(StorageNodeManagerTest, RejectsClusterOutsideSubvolume) {
  const BlobfsSubvolume subvolume = Range(512, 10240, 10240);
  std::vector<uint64_t> parent;
  EXPECT_EQ(ConvertBlobfsClustersToParent({10240}, subvolume, &parent),
            -ERANGE);
  EXPECT_TRUE(parent.empty());
  EXPECT_EQ(ConvertBlobfsClustersToParent({8192, 10240}, subvolume, &parent),
            -ERANGE);
  EXPECT_TRUE(parent.empty());
}

TEST(StorageNodeManagerTest, RejectsParentOverflow) {
  const BlobfsSubvolume subvolume = Range(512, UINT64_MAX - 1024, 4096);
  std::vector<uint64_t> parent;
  EXPECT_EQ(ConvertBlobfsClustersToParent({2048}, subvolume, &parent),
            -EOVERFLOW);
  EXPECT_TRUE(parent.empty());
}

TEST(StorageNodeManagerTest, RejectsInvalidGeometryAndOutput) {
  std::vector<uint64_t> parent;
  EXPECT_EQ(ConvertBlobfsClustersToParent({0}, Range(0, 0, 2048), &parent),
            -EINVAL);
  EXPECT_EQ(ConvertBlobfsClustersToParent({0}, Range(1536, 0, 2048), &parent),
            -EINVAL);
  EXPECT_EQ(ConvertBlobfsClustersToParent({0}, Range(512, 0, 0), &parent),
            -EINVAL);
  EXPECT_EQ(ConvertBlobfsClustersToParent({0}, Range(512, 0, 2048), nullptr),
            -EINVAL);
}

}  // namespace
}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
