#include "db/compaction_reservation.h"

#include <algorithm>
#include <vector>

#include "gtest/gtest.h"
#include "leveldb/comparator.h"

namespace leveldb {
namespace {

ReserveRequest Request(uint64_t job_id, uint64_t file_number, const char* lo,
                       const char* hi, int level, bool is_read = false) {
  ReserveRequest req;
  req.job_id = job_id;
  req.source_level = level;
  req.input_files = {file_number};
  req.source_write = {lo, hi, level, is_read};
  req.output_write.level = -1;
  req.grandparent_read.level = -1;
  return req;
}

TEST(CompactionReservationTest, L0OverlapIsSymmetricAndFilesStayExclusive) {
  for (bool first_intra : {false, true}) {
    for (bool second_intra : {false, true}) {
      SCOPED_TRACE(::testing::Message() << first_intra << " " << second_intra);
      CompactionReservationTable table(BytewiseComparator());
      auto first = Request(1, 11, "a", "m", 0);
      first.is_l0_intra = first.source_write.is_l0_intra = first_intra;
      auto second = Request(2, 22, "m", "z", 0);
      second.is_l0_intra = second.source_write.is_l0_intra = second_intra;
      ASSERT_TRUE(table.TryReserve(first).ok());
      const Status overlap = table.TryReserve(second);
      if (first_intra && second_intra) {
        ASSERT_TRUE(overlap.ok()) << overlap.ToString();
        ASSERT_TRUE(table.Release(second.job_id, second.attempt, false).ok());
        second.input_files = first.input_files;
        EXPECT_TRUE(table.TryReserve(second).IsInvalidArgument());
      } else {
        EXPECT_TRUE(overlap.IsInvalidArgument());
      }
    }
  }
}

TEST(CompactionReservationTest, SameFileExclusive) {
  CompactionReservationTable table(BytewiseComparator());
  ReserveRequest first = Request(1, 7, "a", "b", 1);
  ReserveRequest second = Request(2, 7, "c", "d", 1);
  EXPECT_TRUE(table.TryReserve(first).ok());
  EXPECT_TRUE(table.TryReserve(second).IsInvalidArgument());
  EXPECT_TRUE(table.Release(1, 1, false).ok());
  EXPECT_TRUE(table.TryReserve(second).ok());
}

TEST(CompactionReservationTest, SameLevelWriteOverlap) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "m", 1)).ok());
  EXPECT_TRUE(table.TryReserve(Request(2, 2, "m", "z", 1)).IsInvalidArgument());
}

TEST(CompactionReservationTest, SameLevelWriteDisjoint) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "b", 1)).ok());
  EXPECT_TRUE(table.TryReserve(Request(2, 2, "c", "d", 1)).ok());
}

TEST(CompactionReservationTest, WriteVsReadSameLevel) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "m", 1)).ok());
  EXPECT_TRUE(
      table.TryReserve(Request(2, 2, "m", "z", 1, true)).IsInvalidArgument());
}

TEST(CompactionReservationTest, ReadVsReadShare) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "m", 1, true)).ok());
  EXPECT_TRUE(table.TryReserve(Request(2, 2, "m", "z", 1, true)).ok());
}

TEST(CompactionReservationTest, DifferentLevelIntervalsOk) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "z", 1)).ok());
  EXPECT_TRUE(table.TryReserve(Request(2, 2, "a", "z", 3)).ok());
}

TEST(CompactionReservationTest, AdjacentLevelFilesConflictViaFileSet) {
  CompactionReservationTable table(BytewiseComparator());
  ReserveRequest first = Request(1, 10, "a", "b", 1);
  first.input_files.push_back(20);
  ReserveRequest second = Request(2, 20, "c", "d", 2);
  EXPECT_TRUE(table.TryReserve(first).ok());
  EXPECT_TRUE(table.TryReserve(second).IsInvalidArgument());
}

TEST(CompactionReservationTest, ReleaseIdempotent) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 7, "a", "b", 1)).ok());
  EXPECT_TRUE(table.Release(1, 1, true).ok());
  EXPECT_TRUE(table.Release(1, 1, false).ok());
  EXPECT_TRUE(table.Release(1, 1, false).ok());
  EXPECT_EQ(table.ReservedJobCount(), 0);
  EXPECT_FALSE(table.ContainsFile(7));
}

TEST(CompactionReservationTest, UnknownReleaseOk) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.Release(99, 1, false).ok());
}

TEST(CompactionReservationTest, CopyReservedFilesSnapshot) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 11, "a", "b", 1)).ok());
  EXPECT_TRUE(table.TryReserve(Request(2, 22, "c", "d", 2)).ok());
  std::vector<uint64_t> files;
  table.CopyReservedFiles(&files);
  std::sort(files.begin(), files.end());
  ASSERT_EQ(files.size(), 2u);
  EXPECT_EQ(files[0], 11u);
  EXPECT_EQ(files[1], 22u);
  EXPECT_TRUE(table.Release(1, 1, true).ok());
  files.clear();
  table.CopyReservedFiles(&files);
  ASSERT_EQ(files.size(), 1u);
  EXPECT_EQ(files[0], 22u);
}

TEST(CompactionReservationTest, CopyReservedIntervalsSnapshot) {
  CompactionReservationTable table(BytewiseComparator());
  ReserveRequest first = Request(1, 11, "a", "b", 1);
  first.output_write = {"c", "d", 2, false};
  first.grandparent_read = {"e", "f", 3, true};
  EXPECT_TRUE(table.TryReserve(first).ok());
  std::vector<ClosedInterval> intervals;
  table.CopyReservedIntervals(&intervals);
  ASSERT_EQ(intervals.size(), 3u);
  EXPECT_EQ(intervals[0].level, 1);
  EXPECT_EQ(intervals[0].lo, "a");
  EXPECT_EQ(intervals[0].hi, "b");
  EXPECT_FALSE(intervals[0].is_read);
  EXPECT_EQ(intervals[1].level, 2);
  EXPECT_EQ(intervals[2].level, 3);
  EXPECT_TRUE(intervals[2].is_read);
  EXPECT_TRUE(table.Release(1, 1, true).ok());
  intervals.clear();
  table.CopyReservedIntervals(&intervals);
  EXPECT_TRUE(intervals.empty());
}

TEST(CompactionReservationTest, StaleMirrorStatusIsExactToken) {
  EXPECT_TRUE(IsStaleMirrorReserveStatus(kReserveInputNotLive));
  EXPECT_FALSE(IsStaleMirrorReserveStatus("conflict"));
  EXPECT_FALSE(IsStaleMirrorReserveStatus("IO error: input file not live"));
}

TEST(CompactionReservationTest, FailedReserveDoesNotInsert) {
  CompactionReservationTable table(BytewiseComparator());
  EXPECT_TRUE(table.TryReserve(Request(1, 1, "a", "m", 1)).ok());
  EXPECT_EQ(table.ReservedJobCount(), 1);
  EXPECT_TRUE(table.ContainsFile(1));
  EXPECT_TRUE(table.TryReserve(Request(2, 2, "m", "z", 1)).IsInvalidArgument());
  EXPECT_EQ(table.ReservedJobCount(), 1);
  EXPECT_FALSE(table.ContainsFile(2));
}

TEST(CompactionReservationTest, ReleaseAllDropsJobsAndTokens) {
  CompactionReservationTable table(BytewiseComparator());
  ASSERT_TRUE(table.TryReserve(Request(1, 11, "a", "b", 0)).ok());
  ASSERT_TRUE(table.TryReserve(Request(2, 22, "c", "d", 1)).ok());
  EXPECT_EQ(table.ReservedJobCount(), 2);
  EXPECT_TRUE(table.ContainsFile(11));
  EXPECT_TRUE(table.ContainsFile(22));
  table.ReleaseAll();
  EXPECT_EQ(table.ReservedJobCount(), 0);
  EXPECT_FALSE(table.ContainsFile(11));
  EXPECT_FALSE(table.ContainsFile(22));
  EXPECT_TRUE(table.TryReserve(Request(3, 11, "a", "b", 0)).ok());
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
