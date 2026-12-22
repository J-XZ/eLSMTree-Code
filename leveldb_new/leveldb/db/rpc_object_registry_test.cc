#include "db/rpc_object_registry.h"

#include <vector>

#include "gtest/gtest.h"

namespace leveldb {
namespace {

TEST(RpcObjectRegistryTest, DuplicateTakeDoesNotReturnThePointerAgain) {
  RpcObjectRegistry reg(7);
  int obj = 1;
  RpcObjectHandle h = reg.Register(&obj, RpcObjectKind::kIterator);
  EXPECT_EQ(&obj, reg.Take(h, RpcObjectKind::kIterator));
  EXPECT_EQ(nullptr, reg.Take(h, RpcObjectKind::kIterator));
  EXPECT_EQ(nullptr, reg.Lookup(h, RpcObjectKind::kIterator));
}

TEST(RpcObjectRegistryTest, AddressReuseDoesNotAliasTheOldHandle) {
  RpcObjectRegistry reg(7);
  int first = 1;
  RpcObjectHandle old_handle = reg.Register(&first, RpcObjectKind::kIterator);
  EXPECT_EQ(&first, reg.Take(old_handle, RpcObjectKind::kIterator));
  int second = 2;
  RpcObjectHandle new_handle = reg.Register(&second, RpcObjectKind::kIterator);
  EXPECT_EQ(nullptr, reg.Lookup(old_handle, RpcObjectKind::kIterator));
  EXPECT_EQ(&second, reg.Lookup(new_handle, RpcObjectKind::kIterator));
  EXPECT_NE(old_handle.generation, new_handle.generation);
}

TEST(RpcObjectRegistryTest, WrongEpochIsRejected) {
  RpcObjectRegistry live(11);
  RpcObjectRegistry stale(12);
  int obj = 1;
  RpcObjectHandle h = stale.Register(&obj, RpcObjectKind::kVersion);
  h.epoch = 11;
  EXPECT_EQ(nullptr, live.Lookup(h, RpcObjectKind::kVersion));
  EXPECT_EQ(nullptr, live.Take(h, RpcObjectKind::kVersion));
}

TEST(RpcObjectRegistryTest, WrongKindIsRejected) {
  RpcObjectRegistry reg(7);
  int obj = 1;
  RpcObjectHandle h = reg.Register(&obj, RpcObjectKind::kVersion);
  EXPECT_EQ(nullptr, reg.Lookup(h, RpcObjectKind::kIterator));
  EXPECT_EQ(nullptr, reg.Take(h, RpcObjectKind::kCopySync));
  EXPECT_EQ(&obj, reg.Lookup(h, RpcObjectKind::kVersion));
}

TEST(RpcObjectRegistryTest, EmptyHandleIsNeverLive) {
  RpcObjectRegistry reg(7);
  EXPECT_EQ(nullptr, reg.Lookup(RpcObjectHandle{}, RpcObjectKind::kVersion));
  EXPECT_EQ(nullptr, reg.Take(RpcObjectHandle{}, RpcObjectKind::kVersion));
}

TEST(RpcObjectRegistryTest, WithLiveMutatesUntilTake) {
  RpcObjectRegistry reg(7);
  int obj = 0;
  RpcObjectHandle h = reg.Register(&obj, RpcObjectKind::kCopySync);
  EXPECT_TRUE(reg.WithLive(h, RpcObjectKind::kCopySync,
                           [](void* p) { *static_cast<int*>(p) += 1; }));
  EXPECT_EQ(1, obj);
  EXPECT_EQ(&obj, reg.Take(h, RpcObjectKind::kCopySync));
  EXPECT_FALSE(reg.WithLive(h, RpcObjectKind::kCopySync,
                            [](void* p) { *static_cast<int*>(p) += 1; }));
  EXPECT_EQ(1, obj);
}

TEST(RpcObjectRegistryTest, WithLiveRejectsWrongKind) {
  RpcObjectRegistry reg(7);
  int obj = 1;
  RpcObjectHandle h = reg.Register(&obj, RpcObjectKind::kVersion);
  EXPECT_FALSE(reg.WithLive(h, RpcObjectKind::kCopySync,
                            [](void* p) { *static_cast<int*>(p) = 9; }));
  EXPECT_EQ(1, obj);
}

TEST(RpcObjectRegistryTest, NPinsOnSameObjectNeedNTakes) {
  RpcObjectRegistry reg(7);
  int obj = 1;
  std::vector<RpcObjectHandle> hs;
  const int kN = 6;
  for (int i = 0; i < kN; ++i) {
    hs.push_back(reg.Register(&obj, RpcObjectKind::kVersion));
  }
  for (int i = 0; i < kN; ++i) {
    EXPECT_EQ(&obj, reg.Take(hs[i], RpcObjectKind::kVersion));
  }
  for (int i = 0; i < kN; ++i) {
    EXPECT_EQ(nullptr, reg.Take(hs[i], RpcObjectKind::kVersion));
  }
}

TEST(RpcObjectRegistryTest, SharedHandleSecondTakeIsNull) {
  // Scheme B / a single handle reused by N Unref RPCs: first Take wins,
  // the rest are no-ops — that is the leak/UAF the per-follower pin avoids.
  RpcObjectRegistry reg(7);
  int obj = 1;
  RpcObjectHandle h = reg.Register(&obj, RpcObjectKind::kVersion);
  EXPECT_EQ(&obj, reg.Take(h, RpcObjectKind::kVersion));
  EXPECT_EQ(nullptr, reg.Take(h, RpcObjectKind::kVersion));
  EXPECT_EQ(nullptr, reg.Take(h, RpcObjectKind::kVersion));
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
