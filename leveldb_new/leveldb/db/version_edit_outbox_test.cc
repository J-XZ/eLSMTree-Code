#include "db/version_edit_outbox.h"

#include "gtest/gtest.h"

namespace leveldb {

static VersionEditLight MakeLight(int file_base) {
  VersionEditLight vel;
  FileMetaData f;
  f.number = file_base;
  f.file_size = 1024;
  f.smallest.DecodeFrom(Slice("a"));
  f.largest.DecodeFrom(Slice("z"));
  vel.new_files_.emplace_back(1, f);
  vel.deleted_files_.insert(std::make_pair(1, file_base - 1));
  return vel;
}

TEST(VersionEditOutboxTest, AppendAndGet) {
  VersionEditOutbox outbox;
  OrderedVersionEdit o1, o2, o3;
  ASSERT_TRUE(outbox.Append(MakeLight(100), &o1).ok());
  ASSERT_EQ(o1.edit_id, 1u);
  ASSERT_EQ(o1.prev_edit_id, 0u);
  ASSERT_TRUE(outbox.Append(MakeLight(101), &o2).ok());
  ASSERT_EQ(o2.prev_edit_id, 1u);
  ASSERT_TRUE(outbox.Append(MakeLight(102), &o3).ok());

  std::vector<OrderedVersionEdit> got;
  ASSERT_TRUE(outbox.GetEdits(1, 2, &got).ok());
  ASSERT_EQ(got.size(), 2u);
  ASSERT_EQ(got[0].edit_id, 1u);
  ASSERT_EQ(got[1].edit_id, 2u);

  ASSERT_TRUE(outbox.GetEdits(2, 0, &got).ok());  // to==0 → up to latest
  ASSERT_EQ(got.size(), 2u);

  outbox.TruncateUpTo(2);
  ASSERT_TRUE(outbox.GetEdits(1, 2, &got).IsNotFound());
  ASSERT_TRUE(outbox.GetEdits(3, 3, &got).ok());
  ASSERT_EQ(got.size(), 1u);
  EXPECT_EQ(got.front().edit_id, 3u);
  EXPECT_EQ(outbox.PendingCount(), 1u);
}

TEST(VersionEditOutboxTest, BoundedPendingBackpressure) {
  VersionEditOutbox outbox;
  OrderedVersionEdit o;
  for (size_t i = 0; i < VersionEditOutbox::kMaxPending; ++i) {
    ASSERT_TRUE(outbox.Append(MakeLight(300 + static_cast<int>(i)), &o).ok());
  }
  Status s = outbox.Append(MakeLight(9999), &o);
  ASSERT_TRUE(s.IsIOError());
  ASSERT_NE(s.ToString().find("backpressure"), std::string::npos);
  outbox.TruncateUpTo(5000);
  ASSERT_TRUE(outbox.Append(MakeLight(10000), &o).ok());
}

TEST(VersionEditOutboxTest, StartNewEpochResetsSequenceInMemory) {
  VersionEditOutbox outbox;
  OrderedVersionEdit o;
  for (int i = 0; i < 3; ++i) {
    ASSERT_TRUE(outbox.Append(MakeLight(500 + i), &o).ok());
  }
  ASSERT_EQ(o.epoch, 1u);

  outbox.StartNewEpoch(2, 0);
  ASSERT_EQ(outbox.Epoch(), 2u);
  ASSERT_EQ(outbox.NextEditId(), 1u);
  ASSERT_EQ(outbox.PendingCount(), 0u);

  ASSERT_TRUE(outbox.Append(MakeLight(600), &o).ok());
  ASSERT_EQ(o.epoch, 2u);
  ASSERT_EQ(o.edit_id, 1u);
  ASSERT_EQ(o.prev_edit_id, 0u);

  outbox.StartNewEpoch(3, 71);
  EXPECT_EQ(outbox.NextEditId(), 72u);
  ASSERT_TRUE(outbox.Append(MakeLight(601), &o).ok());
  EXPECT_EQ(o.epoch, 3u);
  EXPECT_EQ(o.prev_edit_id, 71u);
  EXPECT_EQ(o.edit_id, 72u);
  std::vector<OrderedVersionEdit> replay;
  EXPECT_TRUE(outbox.GetEdits(71, 72, &replay).IsNotFound());
  ASSERT_TRUE(outbox.GetEdits(72, 72, &replay).ok());
  ASSERT_EQ(replay.size(), 1u);
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
