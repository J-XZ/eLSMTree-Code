#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/tombstone_gc.h"
#include "gtest/gtest.h"
#include "leveldb/comparator.h"
#include "util/random.h"
#include "xzxz.pb.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace leveldb {
struct MainObsoleteFilesTestPeer {
  using Edit = DBImpl::PendingObsoleteEdit;
  using Sweep = DBImpl::ObsoleteDirectorySweep;

  static auto IsPinned(FileType type, uint64_t number, int64_t owner,
                       const std::set<uint64_t>& live,
                       const std::map<uint64_t, uint64_t>& floors) {
    return DBImpl::ObsoleteFileIsPinned(type, number, owner, live, 40, 30, 2,
                                        floors);
  }

  static void Collect(std::deque<Edit>& edits, uint64_t watermark,
                      std::set<std::string>& candidates,
                      std::set<uint64_t>& live) {
    DBImpl::CollectObsoleteEdits(edits, watermark, candidates, live);
  }
};

TEST(MainObsoleteFiles, ListsOncePerSlotAndRetriesFailedListing) {
  MainObsoleteFilesTestPeer::Sweep sweep;
  EXPECT_TRUE(sweep.Needed(0));
  EXPECT_TRUE(sweep.Needed(0));
  sweep.MarkComplete(0);
  EXPECT_FALSE(sweep.Needed(0));
  EXPECT_TRUE(sweep.Needed(2));
  sweep.MarkComplete(2);
  EXPECT_FALSE(sweep.Needed(2));
}

TEST(MainObsoleteFiles, KeepsBothConsumerPinsAndLiveOutputs) {
  using Peer = MainObsoleteFilesTestPeer;
  std::deque<Peer::Edit> followers{{3, {10, 11}}, {4, {12}}};
  std::deque<Peer::Edit> copies{{7, {10}}, {8, {13}}};
  std::set<std::string> candidates;
  std::set<uint64_t> live{11};
  Peer::Collect(followers, 3, candidates, live);
  Peer::Collect(copies, 6, candidates, live);
  EXPECT_EQ(candidates, (std::set<std::string>{"000010.ldb", "000011.ldb"}));
  EXPECT_TRUE(Peer::IsPinned(kTableFile, 10, -2, live, {}));
  EXPECT_TRUE(Peer::IsPinned(kTableFile, 11, -2, live, {}));
  EXPECT_TRUE(Peer::IsPinned(kTempFile, 11, -2, live, {}));

  live = {11};
  Peer::Collect(followers, 4, candidates, live);
  Peer::Collect(copies, 7, candidates, live);
  EXPECT_FALSE(Peer::IsPinned(kTableFile, 10, -2, live, {}));
  EXPECT_TRUE(Peer::IsPinned(kTableFile, 11, -2, live, {}));
  EXPECT_FALSE(Peer::IsPinned(kTableFile, 12, -2, live, {}));
  EXPECT_TRUE(Peer::IsPinned(kTableFile, 13, -2, live, {}));
  EXPECT_FALSE(candidates.contains("000013.ldb"));
}

TEST(MainObsoleteFiles, UsesOwnerWalFloorAndKeepsUncertainLogs) {
  using Peer = MainObsoleteFilesTestPeer;
  const std::map<uint64_t, uint64_t> floors{{0, 60}, {1, 20}};
  EXPECT_FALSE(Peer::IsPinned(kLogFile, 29, -1, {29}, floors));
  EXPECT_TRUE(Peer::IsPinned(kLogFile, 30, -1, {}, floors));
  EXPECT_FALSE(Peer::IsPinned(kLogFile, 59, 0, {}, floors));
  EXPECT_TRUE(Peer::IsPinned(kLogFile, 20, 1, {}, floors));
  EXPECT_TRUE(Peer::IsPinned(kLogFile, 20, -2, {}, floors));
  EXPECT_FALSE(Peer::IsPinned(kLogFile, 19, -2, {}, floors));
  EXPECT_TRUE(Peer::IsPinned(kLogFile, 19, 1, {}, {{0, 60}}));
  EXPECT_FALSE(Peer::IsPinned(kDescriptorFile, 39, -2, {}, floors));
  EXPECT_TRUE(Peer::IsPinned(kDescriptorFile, 40, -2, {}, floors));
  EXPECT_TRUE(Peer::IsPinned(kCurrentFile, 0, -2, {}, floors));
}

namespace {

struct Rec {
  std::string user;
  SequenceNumber seq = 0;
  ValueType type = kTypeValue;
  std::string value;
  std::string ikey;
};

std::string EncodeIkey(const Slice& user, SequenceNumber seq, ValueType type) {
  std::string ikey;
  AppendInternalKey(&ikey, ParsedInternalKey(user, seq, type));
  return ikey;
}

Rec MakeRec(const std::string& user, SequenceNumber seq, ValueType type,
            const std::string& value = "v") {
  Rec r;
  r.user = user;
  r.seq = seq;
  r.type = type;
  r.value = value;
  r.ikey = EncodeIkey(user, seq, type);
  return r;
}

int CmpIkey(const InternalKeyComparator& icmp, const std::string& a,
            const std::string& b) {
  return icmp.Compare(a, b);
}

void SortRecs(std::vector<Rec>* recs, const InternalKeyComparator& icmp) {
  std::sort(recs->begin(), recs->end(), [&](const Rec& a, const Rec& b) {
    return CmpIkey(icmp, a.ikey, b.ikey) < 0;
  });
}

bool GetVisible(const std::vector<Rec>& sorted, const Slice& user,
                SequenceNumber snap, const Comparator* ucmp,
                std::string* value) {
  for (const auto& r : sorted) {
    if (ucmp->Compare(r.user, user) != 0) {
      continue;
    }
    if (r.seq > snap) {
      continue;
    }
    if (r.type == kTypeDeletion) {
      return false;
    }
    *value = r.value;
    return true;
  }
  return false;
}

Status CompactRecs(const std::vector<Rec>& in_sorted, const std::string& lower,
                   const std::string& upper, int input_level, uint64_t min_seq,
                   const InternalKeyComparator& icmp, std::vector<Rec>* out,
                   CompactStats* stats, bool allow_tombstone_elision = true) {
  SubcompactionBoundState bounds;
  Status s = InitSubcompactionBounds(lower, upper, &bounds);
  if (!s.ok()) {
    return s;
  }
  std::vector<std::pair<Slice, Slice>> kvs;
  kvs.reserve(in_sorted.size());
  for (const auto& r : in_sorted) {
    kvs.emplace_back(r.ikey, r.value);
  }
  std::vector<std::pair<Slice, Slice>> kept;
  s = CompactSortedInternalKeys(kvs, bounds, input_level, min_seq, icmp, &kept,
                                stats, allow_tombstone_elision);
  if (!s.ok()) {
    return s;
  }
  out->clear();
  std::map<std::string, const Rec*> by_ikey;
  for (const auto& r : in_sorted) {
    by_ikey[r.ikey] = &r;
  }
  for (const auto& kv : kept) {
    auto it = by_ikey.find(kv.first.ToString());
    EXPECT_TRUE(it != by_ikey.end());
    if (it != by_ikey.end()) {
      out->push_back(*it->second);
    }
  }
  EXPECT_EQ(lower, bounds.raw_lower_bound);
  EXPECT_EQ(upper, bounds.raw_upper_bound);
  return s;
}

void ExpectSameVisible(const std::vector<Rec>& a, const std::vector<Rec>& b,
                       const std::vector<std::string>& users,
                       const std::vector<SequenceNumber>& snaps,
                       const Comparator* ucmp) {
  for (const auto& u : users) {
    for (SequenceNumber snap : snaps) {
      std::string va;
      std::string vb;
      const bool fa = GetVisible(a, u, snap, ucmp, &va);
      const bool fb = GetVisible(b, u, snap, ucmp, &vb);
      EXPECT_EQ(fa, fb) << "user=" << u << " snap=" << snap;
      if (fa && fb) {
        EXPECT_EQ(va, vb) << "user=" << u << " snap=" << snap;
      }
    }
  }
}

void ExpectStrictlyOrdered(const std::vector<Rec>& recs,
                           const InternalKeyComparator& icmp) {
  for (size_t i = 1; i < recs.size(); ++i) {
    EXPECT_LT(CmpIkey(icmp, recs[i - 1].ikey, recs[i].ikey), 0);
  }
}

void ExpectInRange(const std::vector<Rec>& recs, const std::string& lower,
                   const std::string& upper,
                   const InternalKeyComparator& icmp) {
  for (const auto& r : recs) {
    if (!lower.empty()) {
      EXPECT_GE(CmpIkey(icmp, r.ikey, lower), 0);
    }
    if (!upper.empty()) {
      EXPECT_LT(CmpIkey(icmp, r.ikey, upper), 0);
    }
  }
}

class FirstByteComparator : public Comparator {
 public:
  const char* Name() const override { return "leveldb.FirstByteComparator"; }
  int Compare(const Slice& a, const Slice& b) const override {
    const unsigned char x = a.empty() ? 0 : static_cast<unsigned char>(a[0]);
    const unsigned char y = b.empty() ? 0 : static_cast<unsigned char>(b[0]);
    if (x < y) {
      return -1;
    }
    if (x > y) {
      return 1;
    }
    return 0;
  }
  void FindShortestSeparator(std::string* /*start*/,
                             const Slice& /*limit*/) const override {}
  void FindShortSuccessor(std::string* /*key*/) const override {}
};

}  // namespace

TEST(TombstoneGc, BottomOutputLevelConstant) {
  ASSERT_EQ(config::kNumLevels, 7);
  EXPECT_EQ(kBottomOutputInputLevel, 5);
  EXPECT_TRUE(IsBottomOutputInputLevel(5));
  for (int l = 0; l < 5; ++l) {
    EXPECT_FALSE(IsBottomOutputInputLevel(l));
  }
  EXPECT_FALSE(IsBottomOutputInputLevel(6));
}

TEST(TombstoneGc, InputLevelProtoRoundTripLocalAndRemote) {
  for (int level = 0; level <= 5; ++level) {
    SubCompactionMeta meta(level);
    meta.preserve_tombstones = level % 2 != 0;
    meta.min_internal_key_include = EncodeIkey("a", 10, kTypeValue);
    meta.max_internal_key_not_include = EncodeIkey("z", 9, kTypeValue);
    meta.reuse_gap_starts = {EncodeIkey("b", 256, kTypeDeletion),
                             EncodeIkey("x", 8, kTypeValue)};
    DoSubCompactionArg arg;
    arg.set_min_seq(42);
    arg.set_input_level(0);  // would be the old overwrite-with-default bug
    SubCompactionMeta2DoSubCompactionArg(meta, &arg);
    EXPECT_EQ(arg.input_level(), level);
    EXPECT_EQ(arg.min_seq(), 42);

    std::string bytes;
    ASSERT_TRUE(arg.SerializeToString(&bytes));
    DoSubCompactionArg parsed;
    ASSERT_TRUE(parsed.ParseFromString(bytes));
    EXPECT_EQ(parsed.input_level(), level);

    SubCompactionMeta meta2;
    DoSubCompactionArg2SubCompactionMeta(parsed, &meta2);
    EXPECT_EQ(meta2.input_level, level);
    EXPECT_EQ(meta2.preserve_tombstones, level % 2 != 0);
    EXPECT_EQ(meta2.min_internal_key_include, meta.min_internal_key_include);
    EXPECT_EQ(meta2.max_internal_key_not_include,
              meta.max_internal_key_not_include);
    EXPECT_EQ(meta2.reuse_gap_starts, meta.reuse_gap_starts);
  }
}

namespace {

std::vector<CompactionBlockBoundary> SortedBlockBoundaries(
    std::vector<DataBlockMeta>& blocks, const InternalKeyComparator& icmp) {
  std::vector<CompactionBlockBoundary> boundaries;
  for (size_t i = 0; i < blocks.size(); ++i) {
    auto& block = blocks[i];
    boundaries.push_back({&block, block.min_internal_key, i % 2, true});
    boundaries.push_back({&block, block.max_internal_key, i % 2, false});
  }
  std::sort(
      boundaries.begin(), boundaries.end(), [&](const auto& a, const auto& b) {
        const int order = icmp.Compare(a.key, b.key);
        return order < 0 || (order == 0 && a.starts_block && !b.starts_block);
      });
  return boundaries;
}

DataBlockMeta SingleKeyBlock(const std::string& user, uint64_t offset,
                             uint64_t size = 4096, uint64_t seq = 1) {
  const std::string key = EncodeIkey(user, seq, kTypeValue);
  return {{offset}, {size}, key, key};
}

}  // namespace

TEST(SubcompactionReuse, RequiresStrictUserKeySeparationOnBothSides) {
  FirstByteComparator user_cmp;
  InternalKeyComparator icmp(&user_cmp);
  std::vector<DataBlockMeta> blocks{
      SingleKeyBlock("a", 1), SingleKeyBlock("b0", 2, 4096, 5),
      SingleKeyBlock("b1", 3, 4096, 4), SingleKeyBlock("c", 4)};
  const auto boundaries = SortedBlockBoundaries(blocks, icmp);
  const auto selection =
      ClassifyCompactionBlocks(boundaries, 2, &user_cmp, true);
  EXPECT_EQ(selection.reused,
            (std::vector<DataBlockMeta*>{&blocks[0], &blocks[3]}));
  EXPECT_EQ(selection.reuse_positions, (std::vector<size_t>{0, 6}));
  EXPECT_EQ(selection.non_reused[0], (std::vector<DataBlockMeta*>{&blocks[2]}));
  EXPECT_EQ(selection.non_reused[1], (std::vector<DataBlockMeta*>{&blocks[1]}));
  EXPECT_EQ(selection.retired_offsets, (std::vector<uint64_t>{2, 3}));

  const auto all = ClassifyCompactionBlocks(boundaries, 2, &user_cmp, false);
  EXPECT_TRUE(all.reused.empty());
  EXPECT_TRUE(all.reuse_positions.empty());
  EXPECT_EQ(all.retired_offsets, (std::vector<uint64_t>{1, 2, 3, 4}));
}

TEST(SubcompactionReuse, ReusableBlocksDoNotCreateTasksAndGapsCollapse) {
  const auto* user_cmp = BytewiseComparator();
  InternalKeyComparator icmp(user_cmp);
  std::vector<DataBlockMeta> blocks;
  for (size_t i = 100; i < 230; ++i) {
    blocks.push_back(SingleKeyBlock(std::to_string(i), i));
  }
  auto boundaries = SortedBlockBoundaries(blocks, icmp);
  auto selection = ClassifyCompactionBlocks(boundaries, 2, user_cmp, true);
  ASSERT_EQ(selection.reused.size(), 130u);
  std::vector<SubcompactionRange> ranges;
  ASSERT_TRUE(PlanSubcompactionRanges(boundaries, selection.reuse_positions, 2,
                                      3, kDoSubCompactionGroupMaxBytes, icmp,
                                      &ranges)
                  .ok());
  EXPECT_TRUE(ranges.empty());

  for (size_t i : {125, 150, 175}) {
    blocks.push_back(SingleKeyBlock(std::to_string(i), i + 200, 4096, 2));
  }
  boundaries = SortedBlockBoundaries(blocks, icmp);
  selection = ClassifyCompactionBlocks(boundaries, 2, user_cmp, true);
  ASSERT_EQ(selection.reused.size(), 127u);
  ASSERT_TRUE(PlanSubcompactionRanges(boundaries, selection.reuse_positions, 2,
                                      3, kDoSubCompactionGroupMaxBytes, icmp,
                                      &ranges)
                  .ok());
  ASSERT_FALSE(ranges.empty());
  EXPECT_LE(ranges.size(), 3u);
  std::vector<std::string> gaps;
  for (const auto& range : ranges) {
    for (const auto& gap : range.reuse_gap_starts) {
      EXPECT_TRUE(range.lower.empty() || icmp.Compare(range.lower, gap) < 0);
      EXPECT_TRUE(range.upper.empty() || icmp.Compare(gap, range.upper) < 0);
      gaps.push_back(gap);
    }
  }
  EXPECT_EQ(gaps,
            (std::vector<std::string>{
                blocks[0].min_internal_key, blocks[26].min_internal_key,
                blocks[51].min_internal_key, blocks[76].min_internal_key}));
}

TEST(SubcompactionReuse, BalancesPayloadAndSplitsOversizedWireRanges) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<DataBlockMeta> blocks{
      SingleKeyBlock("a", 1, 40960), SingleKeyBlock("b", 2),
      SingleKeyBlock("c", 3),        SingleKeyBlock("d", 4),
      SingleKeyBlock("e", 5),        SingleKeyBlock("f", 6)};
  const auto boundaries = SortedBlockBoundaries(blocks, icmp);
  std::vector<SubcompactionRange> ranges;
  ASSERT_TRUE(PlanSubcompactionRanges(boundaries, {}, 2, 2,
                                      kDoSubCompactionGroupMaxBytes, icmp,
                                      &ranges)
                  .ok());
  ASSERT_EQ(ranges.size(), 2u);
  EXPECT_EQ(ranges[0].upper.ToString(), blocks[1].min_internal_key);
  EXPECT_EQ(ranges[1].lower, ranges[0].upper);

  constexpr size_t wire_limit = 90;
  ASSERT_TRUE(
      PlanSubcompactionRanges(boundaries, {}, 2, 1, wire_limit, icmp, &ranges)
          .ok());
  ASSERT_GT(ranges.size(), 1u);
  size_t assigned_blocks = 0;
  for (const auto& range : ranges) {
    SubCompactionMeta task;
    task.min_internal_key_include = range.lower.ToString();
    task.max_internal_key_not_include = range.upper.ToString();
    task.data_blocks.resize(2);
    for (size_t i = 0; i < blocks.size(); ++i) {
      const auto& block = blocks[i];
      if ((range.lower.empty() ||
           icmp.Compare(range.lower, block.max_internal_key) <= 0) &&
          (range.upper.empty() ||
           icmp.Compare(block.min_internal_key, range.upper) < 0)) {
        task.data_blocks[i % 2].push_back({block.offset, block.size});
        ++assigned_blocks;
      }
    }
    DoSubCompactionArg arg;
    SubCompactionMeta2DoSubCompactionArg(task, &arg);
    EXPECT_LE(arg.ByteSizeLong(), wire_limit);
  }
  EXPECT_EQ(assigned_blocks, blocks.size());
  EXPECT_TRUE(PlanSubcompactionRanges(boundaries, {}, 2, 1, 1, icmp, &ranges)
                  .IsInvalidArgument());
  EXPECT_TRUE(ranges.empty());
}

TEST(SubcompactionReuse, FlushesBeforeNextKeptKeyAfterOneOrMoreGaps) {
  InternalKeyComparator icmp(BytewiseComparator());
  const std::vector<std::string> gaps{
      EncodeIkey("a", 1, kTypeValue), EncodeIkey("c", 1, kTypeValue),
      EncodeIkey("e", 1, kTypeValue), EncodeIkey("z", 1, kTypeValue)};
  ASSERT_TRUE(ValidateReuseGapStarts(gaps, icmp));
  EXPECT_FALSE(ValidateReuseGapStarts({gaps[1], gaps[0]}, icmp));
  EXPECT_FALSE(ValidateReuseGapStarts({gaps[0], gaps[0]}, icmp));
  EXPECT_FALSE(ValidateReuseGapStarts({"bad"}, icmp));
  const std::vector<Rec> input{
      MakeRec("b", 120, kTypeValue), MakeRec("d", 90, kTypeDeletion),
      MakeRec("d", 80, kTypeValue), MakeRec("f", 110, kTypeDeletion),
      MakeRec("f", 95, kTypeValue, "snapshot")};
  SubcompactionBoundState bounds;
  ASSERT_TRUE(InitSubcompactionBounds("", "", &bounds).ok());
  TombstoneGcState state;
  state.lower_reached = true;
  size_t gap_idx = 0;
  std::vector<Rec> kept;
  std::vector<size_t> flush_before;
  for (const auto& rec : input) {
    ParsedInternalKey parsed;
    ASSERT_TRUE(ParseInternalKey(rec.ikey, &parsed));
    if (DecideTombstoneGc(&state, bounds, rec.ikey, parsed,
                          BytewiseComparator(), true, icmp, true,
                          100) != KeyDecision::kKeep) {
      continue;
    }
    if (ShouldFlushAcrossReuseGap(rec.ikey, gaps, true, icmp, kept.empty(),
                                  &gap_idx)) {
      flush_before.push_back(kept.size());
    }
    kept.push_back(rec);
  }
  ASSERT_EQ(kept.size(), 3u);
  EXPECT_EQ(flush_before, (std::vector<size_t>{1}));
  EXPECT_EQ(gap_idx, 3u);
  std::string value;
  EXPECT_FALSE(GetVisible(kept, "d", UINT64_MAX, BytewiseComparator(), &value));
  EXPECT_FALSE(GetVisible(kept, "f", UINT64_MAX, BytewiseComparator(), &value));
  EXPECT_TRUE(GetVisible(kept, "f", 100, BytewiseComparator(), &value));
  EXPECT_EQ(value, "snapshot");
}

TEST(TombstoneGc,
     ZeroMinSeqPreservesPositiveHistoryAcrossSubcompactionBatches) {
  const InternalKeyComparator icmp(BytewiseComparator());
  const std::vector<Rec> input{MakeRec("a", 100, kTypeDeletion),
                               MakeRec("a", 33, kTypeValue, "before"),
                               MakeRec("a", 2, kTypeDeletion),
                               MakeRec("a", 1, kTypeValue, "first"),
                               MakeRec("b", 3, kTypeValue, "latest"),
                               MakeRec("b", 1, kTypeDeletion)};
  for (int level = 0; level <= kBottomOutputInputLevel; ++level) {
    SCOPED_TRACE(level);
    SubCompactionMeta task(level);
    if (level == 0) task.output_level = 0;
    task.preserve_tombstones = true;
    std::vector<SubcompactionGroupBatch> batches;
    FillSubcompactionGroupBatches({task}, 0, 0, 1,
                                  kDoSubCompactionGroupMaxBytes, &batches);
    ASSERT_EQ(batches.size(), 1u);
    DoSubCompactionGroupArg group;
    ASSERT_TRUE(group.ParseFromString(batches.front().arg.SerializeAsString()));
    ASSERT_EQ(group.do_sub_compaction_arg_list_size(), 1);
    const auto& wire = group.do_sub_compaction_arg_list(0);
    SubCompactionMeta remote;
    DoSubCompactionArg2SubCompactionMeta(wire, &remote);
    ASSERT_TRUE(remote.preserve_tombstones);
    ASSERT_EQ(wire.min_seq(), 0u);
    ASSERT_EQ(remote.input_level, level);
    ASSERT_EQ(remote.output_level, task.output_level);
    std::vector<Rec> output;
    ASSERT_TRUE(CompactRecs(input, "", "", remote.input_level, wire.min_seq(),
                            icmp, &output, nullptr, !remote.preserve_tombstones)
                    .ok());
    ASSERT_EQ(input.size(), output.size());
    for (size_t i = 0; i < input.size(); ++i) {
      EXPECT_EQ(input[i].ikey, output[i].ikey);
      EXPECT_EQ(input[i].value, output[i].value);
    }
  }
}

TEST(TombstoneGc, HandoffCutoffAndOldSnapshotSurviveIntraL0WorkPlan) {
  const auto* cmp = BytewiseComparator();
  const InternalKeyComparator icmp(cmp);
  std::vector<DataBlockMeta> blocks{
      SingleKeyBlock("a", 1), SingleKeyBlock("k", 2, 4096, 5),
      SingleKeyBlock("k", 3, 4096, 10), SingleKeyBlock("k", 4, 4096, 20),
      SingleKeyBlock("z", 5)};
  const auto boundaries = SortedBlockBoundaries(blocks, icmp);
  const auto selection = ClassifyCompactionBlocks(boundaries, 2, cmp, true);
  ASSERT_EQ((std::vector<DataBlockMeta*>{&blocks.front(), &blocks.back()}),
            selection.reused);

  std::vector<SubcompactionRange> ranges;
  ASSERT_TRUE(PlanSubcompactionRanges(boundaries, selection.reuse_positions, 1,
                                      1, kDoSubCompactionGroupMaxBytes, icmp,
                                      &ranges)
                  .ok());
  ASSERT_EQ(1u, ranges.size());
  SubCompactionMeta task(0);
  task.output_level = 0;
  task.preserve_tombstones = true;
  task.min_internal_key_include = ranges.front().lower.ToString();
  task.max_internal_key_not_include = ranges.front().upper.ToString();
  task.reuse_gap_starts = ranges.front().reuse_gap_starts;

  const SequenceNumber cutoff = 15;
  std::vector<Rec> input{MakeRec("k", 20, kTypeDeletion),
                         MakeRec("k", 10, kTypeValue, "at handoff"),
                         MakeRec("k", 5, kTypeValue, "at snapshot")};
  for (const auto snapshot : {SequenceNumber{8}, SequenceNumber{25}}) {
    SCOPED_TRACE(snapshot);
    const uint64_t effective_min_seq = std::min(cutoff, snapshot);
    std::vector<SubcompactionGroupBatch> batches;
    FillSubcompactionGroupBatches({task}, effective_min_seq, 0, 1,
                                  kDoSubCompactionGroupMaxBytes, &batches);
    ASSERT_EQ(1u, batches.size());
    ASSERT_EQ(1, batches.front().arg.do_sub_compaction_arg_list_size());
    const auto& wire_task = batches.front().arg.do_sub_compaction_arg_list(0);
    SubCompactionMeta executor_task;
    DoSubCompactionArg2SubCompactionMeta(wire_task, &executor_task);
    EXPECT_TRUE(executor_task.preserve_tombstones);
    EXPECT_EQ(0, executor_task.output_level);
    EXPECT_EQ(effective_min_seq, wire_task.min_seq());

    std::vector<Rec> output;
    ASSERT_TRUE(CompactRecs(input, executor_task.min_internal_key_include,
                            executor_task.max_internal_key_not_include,
                            executor_task.input_level, wire_task.min_seq(),
                            icmp, &output, nullptr,
                            !executor_task.preserve_tombstones)
                    .ok());
    ExpectStrictlyOrdered(output, icmp);
    ExpectSameVisible(input, output, {"k"}, {cutoff, snapshot, 20}, cmp);
    std::string history;
    ASSERT_TRUE(GetVisible(output, "k", cutoff, cmp, &history));
    EXPECT_EQ("at handoff", history);
    EXPECT_FALSE(GetVisible(output, "k", 20, cmp, &history));
    if (snapshot < cutoff) {
      ASSERT_TRUE(GetVisible(output, "k", snapshot, cmp, &history));
      EXPECT_EQ("at snapshot", history);
    }
  }
}

TEST(TombstoneGc, NonBottomNeverDropsTombstone) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  for (int level = 0; level <= 4; ++level) {
    for (uint64_t min_seq : {uint64_t{95}, uint64_t{100}, UINT64_MAX}) {
      std::vector<Rec> out;
      CompactStats st;
      ASSERT_TRUE(
          CompactRecs(in, "", "", level, min_seq, icmp, &out, &st).ok());
      bool saw_del = false;
      for (const auto& r : out) {
        if (r.type == kTypeDeletion && r.seq == 100) {
          saw_del = true;
        }
      }
      EXPECT_TRUE(saw_del) << "level=" << level << " min_seq=" << min_seq;
      std::string v;
      EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &v));
      if (min_seq == 95) {
        ASSERT_TRUE(GetVisible(out, "K", 95, BytewiseComparator(), &v));
        EXPECT_EQ(v, "old");
      }
    }
  }
}

TEST(TombstoneGc, L5NoSnapshotDropsDeleteAndOldValue) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
  EXPECT_TRUE(out.empty());
  std::string v;
  EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &v));
  EXPECT_FALSE(GetVisible(out, "K", 100, BytewiseComparator(), &v));
}

TEST(TombstoneGc, L5Snapshot95KeepsHistory) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 95, icmp, &out, nullptr).ok());
  ASSERT_EQ(out.size(), 2u);
  std::string v;
  EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &v));
  ASSERT_TRUE(GetVisible(out, "K", 95, BytewiseComparator(), &v));
  EXPECT_EQ(v, "old");
}

TEST(TombstoneGc, L5Snapshot100And101DropBoth) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  for (uint64_t min_seq : {uint64_t{100}, uint64_t{101}}) {
    std::vector<Rec> out;
    ASSERT_TRUE(CompactRecs(in, "", "", 5, min_seq, icmp, &out, nullptr).ok());
    EXPECT_TRUE(out.empty()) << min_seq;
    std::string v;
    EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &v));
    EXPECT_FALSE(GetVisible(out, "K", min_seq, BytewiseComparator(), &v));
  }
}

TEST(TombstoneGc, RetainBottomTombstoneWithoutDisablingVersionPruning) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 100, icmp, &out, nullptr, false).ok());
  ASSERT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].type, kTypeDeletion);
  EXPECT_EQ(out[0].seq, 100u);
  std::string value;
  EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &value));
  EXPECT_FALSE(GetVisible(out, "K", 100, BytewiseComparator(), &value));
}

TEST(TombstoneGc, RetainedBottomTombstonePreservesOlderSnapshotValue) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("A", 110, kTypeValue, "anchor"),
                         MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 95, icmp, &out, nullptr, false).ok());
  ASSERT_EQ(out.size(), 3u);
  EXPECT_EQ(out[1].type, kTypeDeletion);
  EXPECT_EQ(out[2].type, kTypeValue);
  std::string value;
  EXPECT_FALSE(GetVisible(out, "K", UINT64_MAX, BytewiseComparator(), &value));
  ASSERT_TRUE(GetVisible(out, "K", 95, BytewiseComparator(), &value));
  EXPECT_EQ(value, "old");
}

TEST(TombstoneGc, MultipleSnapshotsOldestIsWatermark) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 90, icmp, &out, nullptr).ok());
  ASSERT_EQ(out.size(), 2u);
  std::vector<Rec> out2;
  ASSERT_TRUE(
      CompactRecs(out, "", "", 5, UINT64_MAX, icmp, &out2, nullptr).ok());
  EXPECT_TRUE(out2.empty());
}

TEST(TombstoneGc, ComplexVersionChain) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {
      MakeRec("K", 120, kTypeValue, "v120"), MakeRec("K", 100, kTypeDeletion),
      MakeRec("K", 90, kTypeValue, "v90"), MakeRec("K", 80, kTypeDeletion),
      MakeRec("K", 70, kTypeValue, "v70")};
  SortRecs(&in, icmp);
  const SequenceNumber snaps[] = {75, 80, 95, 100, 110, UINT64_MAX};
  for (SequenceNumber oldest : snaps) {
    std::vector<Rec> out;
    ASSERT_TRUE(CompactRecs(in, "", "", 5, oldest, icmp, &out, nullptr).ok());
    ExpectStrictlyOrdered(out, icmp);
    std::vector<SequenceNumber> check;
    const SequenceNumber all_snaps[] = {70,  75,  80,  90,        95,
                                        100, 110, 120, UINT64_MAX};
    for (SequenceNumber s : all_snaps) {
      if (s >= oldest) {
        check.push_back(s);
      }
    }
    ExpectSameVisible(in, out, {"K"}, check, BytewiseComparator());
  }
}

TEST(TombstoneGc, SingleAndRepeatedTombstones) {
  InternalKeyComparator icmp(BytewiseComparator());
  {
    std::vector<Rec> in = {MakeRec("K", 50, kTypeDeletion)};
    std::vector<Rec> out;
    ASSERT_TRUE(
        CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
    EXPECT_TRUE(out.empty());
  }
  {
    std::vector<Rec> in = {MakeRec("K", 50, kTypeDeletion),
                           MakeRec("K", 40, kTypeDeletion),
                           MakeRec("K", 30, kTypeDeletion)};
    SortRecs(&in, icmp);
    std::vector<Rec> out;
    ASSERT_TRUE(
        CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
    EXPECT_TRUE(out.empty());
  }
}

TEST(TombstoneGc, BoundarySplitProtectsUserKeyGroup) {
  InternalKeyComparator icmp(BytewiseComparator());
  Rec del = MakeRec("K", 100, kTypeDeletion);
  Rec val = MakeRec("K", 90, kTypeValue, "old");
  std::vector<Rec> in = {del, val};
  SortRecs(&in, icmp);
  const std::string cut = val.ikey;
  std::vector<Rec> left;
  std::vector<Rec> right;
  CompactStats sl;
  CompactStats sr;
  ASSERT_TRUE(CompactRecs(in, "", cut, 5, UINT64_MAX, icmp, &left, &sl).ok());
  ASSERT_TRUE(CompactRecs(in, cut, "", 5, UINT64_MAX, icmp, &right, &sr).ok());
  EXPECT_EQ(left.size(), 1u);
  EXPECT_EQ(left[0].type, kTypeDeletion);
  EXPECT_EQ(right.size(), 1u);
  EXPECT_EQ(right[0].type, kTypeValue);
  std::vector<Rec> merged = left;
  merged.insert(merged.end(), right.begin(), right.end());
  SortRecs(&merged, icmp);
  std::string v;
  EXPECT_FALSE(GetVisible(merged, "K", UINT64_MAX, BytewiseComparator(), &v));
  ASSERT_TRUE(GetVisible(merged, "K", 95, BytewiseComparator(), &v));
  EXPECT_EQ(v, "old");
}

TEST(TombstoneGc, SameUserKeyAcrossThreeSubcompactions) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 30, kTypeValue, "a"),
                         MakeRec("K", 20, kTypeValue, "b"),
                         MakeRec("K", 10, kTypeValue, "c")};
  SortRecs(&in, icmp);
  const std::string b1 = in[1].ikey;
  const std::string b2 = in[2].ikey;
  std::vector<Rec> t0;
  std::vector<Rec> t1;
  std::vector<Rec> t2;
  ASSERT_TRUE(CompactRecs(in, "", b1, 5, UINT64_MAX, icmp, &t0, nullptr).ok());
  ASSERT_TRUE(CompactRecs(in, b1, b2, 5, UINT64_MAX, icmp, &t1, nullptr).ok());
  ASSERT_TRUE(CompactRecs(in, b2, "", 5, UINT64_MAX, icmp, &t2, nullptr).ok());
  EXPECT_EQ(t0.size(), 1u);
  EXPECT_EQ(t1.size(), 1u);
  EXPECT_EQ(t2.size(), 1u);
}

TEST(TombstoneGc, DeleteEqualsLowerAndUpperInternalBoundary) {
  InternalKeyComparator icmp(BytewiseComparator());
  Rec del = MakeRec("K", 100, kTypeDeletion);
  Rec val = MakeRec("K", 90, kTypeValue, "old");
  Rec other = MakeRec("M", 80, kTypeValue, "m");
  std::vector<Rec> in = {del, val, other};
  SortRecs(&in, icmp);

  std::vector<Rec> at_lower;
  ASSERT_TRUE(
      CompactRecs(in, del.ikey, "", 5, UINT64_MAX, icmp, &at_lower, nullptr)
          .ok());
  ASSERT_FALSE(at_lower.empty());
  EXPECT_EQ(at_lower[0].ikey, del.ikey);

  CompactStats st;
  std::vector<Rec> left_of_upper;
  ASSERT_TRUE(
      CompactRecs(in, "", del.ikey, 5, UINT64_MAX, icmp, &left_of_upper, &st)
          .ok());
  ExpectInRange(left_of_upper, "", del.ikey, icmp);
  EXPECT_TRUE(st.stopped_at_upper);
  for (const auto& r : left_of_upper) {
    EXPECT_NE(r.ikey, del.ikey);
  }

  std::vector<Rec> right;
  ASSERT_TRUE(
      CompactRecs(in, del.ikey, "", 5, UINT64_MAX, icmp, &right, nullptr).ok());
  bool saw_del = false;
  for (const auto& r : right) {
    if (r.ikey == del.ikey) {
      saw_del = true;
    }
  }
  EXPECT_TRUE(saw_del);
}

TEST(TombstoneGc, InteriorTombstoneRecoveredWhenBoundaryIsDifferentUser) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {
      MakeRec("A", 10, kTypeValue, "a"), MakeRec("K", 100, kTypeDeletion),
      MakeRec("K", 90, kTypeValue, "old"), MakeRec("Z", 10, kTypeValue, "z")};
  SortRecs(&in, icmp);
  const std::string lower = in.front().ikey;
  const std::string upper = in.back().ikey;
  std::vector<Rec> out;
  ASSERT_TRUE(
      CompactRecs(in, lower, upper, 5, UINT64_MAX, icmp, &out, nullptr).ok());
  bool saw_k = false;
  for (const auto& r : out) {
    if (r.user == "K") {
      saw_k = true;
    }
  }
  EXPECT_FALSE(saw_k);
  EXPECT_EQ(out.size(), 1u);
  EXPECT_EQ(out[0].user, "A");
}

TEST(TombstoneGc, FirstLastUniqueTaskBounds) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 100, kTypeDeletion),
                         MakeRec("K", 90, kTypeValue, "old")};
  SortRecs(&in, icmp);
  std::vector<Rec> only;
  ASSERT_TRUE(
      CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &only, nullptr).ok());
  EXPECT_TRUE(only.empty());

  std::vector<Rec> first;
  ASSERT_TRUE(
      CompactRecs(in, "", in[1].ikey, 5, UINT64_MAX, icmp, &first, nullptr)
          .ok());
  EXPECT_EQ(first.size(), 1u);

  std::vector<Rec> last;
  ASSERT_TRUE(
      CompactRecs(in, in[0].ikey, "", 5, UINT64_MAX, icmp, &last, nullptr)
          .ok());
  EXPECT_GE(last.size(), 1u);
}

TEST(TombstoneGc, LargeBoundaryUserGroupAllKept) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in;
  for (int i = 50; i >= 1; --i) {
    in.push_back(MakeRec("K", static_cast<SequenceNumber>(i), kTypeValue, "x"));
  }
  in.push_back(MakeRec("Z", 1, kTypeValue, "z"));
  SortRecs(&in, icmp);
  const std::string lower = in.front().ikey;
  const std::string cut = in.back().ikey;
  std::vector<Rec> out;
  ASSERT_TRUE(
      CompactRecs(in, lower, cut, 5, UINT64_MAX, icmp, &out, nullptr).ok());
  EXPECT_EQ(out.size(), 50u);
}

TEST(TombstoneGc, AllInteriorDroppedEmptyOutput) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("K", 5, kTypeDeletion),
                         MakeRec("K", 4, kTypeValue, "a"),
                         MakeRec("K", 3, kTypeValue, "b")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  CompactStats st;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, &st).ok());
  EXPECT_TRUE(out.empty());
  EXPECT_EQ(st.keys_kept, 0u);
}

TEST(TombstoneGc, OutputKeysStayInHalfOpenRangeAndBoundsUnchanged) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in;
  for (char c = 'A'; c <= 'F'; ++c) {
    in.push_back(MakeRec(std::string(1, c), 10, kTypeValue, "v"));
    in.push_back(MakeRec(std::string(1, c), 9, kTypeDeletion));
  }
  SortRecs(&in, icmp);
  const std::string lower = in[2].ikey;
  const std::string upper = in[8].ikey;
  SubcompactionBoundState bounds;
  ASSERT_TRUE(InitSubcompactionBounds(lower, upper, &bounds).ok());
  const std::string lower_copy = bounds.raw_lower_bound;
  const std::string upper_copy = bounds.raw_upper_bound;
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, lower, upper, 5, 8, icmp, &out, nullptr).ok());
  ExpectInRange(out, lower, upper, icmp);
  EXPECT_EQ(bounds.raw_lower_bound, lower_copy);
  EXPECT_EQ(bounds.raw_upper_bound, upper_copy);
  std::vector<Rec> out2;
  ASSERT_TRUE(CompactRecs(in, lower, upper, 5, 8, icmp, &out2, nullptr).ok());
  ASSERT_EQ(out.size(), out2.size());
  for (size_t i = 0; i < out.size(); ++i) {
    EXPECT_EQ(out[i].ikey, out2[i].ikey);
  }
}

TEST(TombstoneGc, StopAtUpperDoesNotReadSentinel) {
  InternalKeyComparator icmp(BytewiseComparator());
  Rec keep = MakeRec("A", 10, kTypeDeletion);
  Rec upper = MakeRec("K", 5, kTypeValue, "k");
  Rec sentinel = MakeRec("Z", 1, kTypeValue, "sentinel");
  std::vector<Rec> in = {keep, upper, sentinel};
  SortRecs(&in, icmp);
  CompactStats st;
  std::vector<Rec> out;
  ASSERT_TRUE(
      CompactRecs(in, "", upper.ikey, 5, UINT64_MAX, icmp, &out, &st).ok());
  EXPECT_TRUE(st.stopped_at_upper);
  EXPECT_EQ(st.keys_seen, 1u);
  for (const auto& r : out) {
    EXPECT_NE(r.value, "sentinel");
    EXPECT_LT(CmpIkey(icmp, r.ikey, upper.ikey), 0);
  }
}

TEST(TombstoneGc, EmptyUserKeyHasLastUserKeyFlag) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("", 20, kTypeDeletion),
                         MakeRec("", 10, kTypeValue, "empty"),
                         MakeRec("A", 5, kTypeValue, "a")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 15, icmp, &out, nullptr).ok());
  std::string v;
  ASSERT_TRUE(GetVisible(out, "", 15, BytewiseComparator(), &v));
  EXPECT_EQ(v, "empty");
  EXPECT_FALSE(GetVisible(out, "", UINT64_MAX, BytewiseComparator(), &v));
}

TEST(TombstoneGc, BinaryUserKeyWithNul) {
  InternalKeyComparator icmp(BytewiseComparator());
  const std::string uk("a\0b", 3);
  std::vector<Rec> in = {MakeRec(uk, 8, kTypeDeletion),
                         MakeRec(uk, 3, kTypeValue, "bin")};
  SortRecs(&in, icmp);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, 4, icmp, &out, nullptr).ok());
  std::string v;
  ASSERT_TRUE(GetVisible(out, uk, 4, BytewiseComparator(), &v));
  EXPECT_EQ(v, "bin");
}

TEST(TombstoneGc, YcsbStyleKey) {
  InternalKeyComparator icmp(BytewiseComparator());
  const std::string uk = "user12345678901234567890";
  std::vector<Rec> in = {MakeRec(uk, 2, kTypeValue, "ycsb")};
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
  ASSERT_EQ(out.size(), 1u);
}

TEST(TombstoneGc, MinimalInternalKey) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {MakeRec("", 1, kTypeValue, "m")};
  EXPECT_EQ(in[0].ikey.size(), 8u);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
  ASSERT_EQ(out.size(), 1u);
}

TEST(TombstoneGc, MalformedBoundaryFailsBeforeOutput) {
  InternalKeyComparator icmp(BytewiseComparator());
  SubcompactionBoundState bounds;
  Status s = InitSubcompactionBounds("bad", "", &bounds);
  EXPECT_TRUE(s.IsCorruption());
  s = InitSubcompactionBounds("", "bad", &bounds);
  EXPECT_TRUE(s.IsCorruption());
}

TEST(TombstoneGc, MalformedCurrentKeyFailsAndDropsPartial) {
  InternalKeyComparator icmp(BytewiseComparator());
  Rec good = MakeRec("A", 1, kTypeValue, "a");
  std::vector<std::pair<Slice, Slice>> kvs;
  kvs.emplace_back(good.ikey, good.value);
  const Slice bad("xyz", 3);
  const Slice bv("v", 1);
  kvs.emplace_back(bad, bv);
  SubcompactionBoundState bounds;
  ASSERT_TRUE(InitSubcompactionBounds("", "", &bounds).ok());
  std::vector<std::pair<Slice, Slice>> out;
  Status s = CompactSortedInternalKeys(kvs, bounds, 5, UINT64_MAX, icmp, &out,
                                       nullptr);
  EXPECT_TRUE(s.IsCorruption());
  EXPECT_TRUE(out.empty());
}

TEST(TombstoneGc, CustomComparatorEqualDifferentBytes) {
  FirstByteComparator ucmp;
  InternalKeyComparator icmp(&ucmp);
  EXPECT_FALSE(UserComparatorIsBytewise(&ucmp));
  std::vector<Rec> in = {MakeRec("A1", 10, kTypeDeletion),
                         MakeRec("A2", 5, kTypeValue, "hidden")};
  SortRecs(&in, icmp);
  EXPECT_EQ(ucmp.Compare("A1", "A2"), 0);
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, UINT64_MAX, icmp, &out, nullptr).ok());
  EXPECT_TRUE(out.empty());
}

TEST(TombstoneGc, BytewiseFastPathPointer) {
  EXPECT_TRUE(UserComparatorIsBytewise(BytewiseComparator()));
  FirstByteComparator ucmp;
  EXPECT_FALSE(UserComparatorIsBytewise(&ucmp));
}

void CheckRandomSeed(uint32_t seed, int nkeys, int nops) {
  InternalKeyComparator icmp(BytewiseComparator());
  Random rnd(seed);
  std::vector<std::string> users;
  for (int i = 0; i < nkeys; ++i) {
    users.push_back("k" + std::to_string(i));
  }
  std::vector<Rec> in;
  const SequenceNumber newest_sequence =
      static_cast<SequenceNumber>(nops) + 1000;
  SequenceNumber seq = newest_sequence;
  for (int i = 0; i < nops; ++i) {
    const std::string& u = users[rnd.Uniform(nkeys)];
    const ValueType t = rnd.OneIn(4) ? kTypeDeletion : kTypeValue;
    in.push_back(MakeRec(u, seq, t, "v" + std::to_string(seq)));
    seq--;
  }
  SortRecs(&in, icmp);
  const uint64_t min_seq =
      rnd.OneIn(5) ? UINT64_MAX : (1000 + rnd.Uniform(nops + 1));
  std::vector<Rec> ref;
  ASSERT_TRUE(CompactRecs(in, "", "", 5, min_seq, icmp, &ref, nullptr).ok());

  std::vector<std::string> cuts;
  if (!in.empty()) {
    const int ncut = 1 + static_cast<int>(rnd.Uniform(4));
    for (int i = 0; i < ncut; ++i) {
      cuts.push_back(in[rnd.Uniform(static_cast<int>(in.size()))].ikey);
    }
    std::sort(cuts.begin(), cuts.end(),
              [&](const std::string& a, const std::string& b) {
                return CmpIkey(icmp, a, b) < 0;
              });
    cuts.erase(std::unique(cuts.begin(), cuts.end()), cuts.end());
  }
  std::vector<std::string> bounds;
  bounds.push_back("");
  bounds.insert(bounds.end(), cuts.begin(), cuts.end());
  bounds.push_back("");
  std::vector<Rec> split_out;
  for (size_t i = 0; i + 1 < bounds.size(); ++i) {
    std::vector<Rec> part;
    ASSERT_TRUE(CompactRecs(in, bounds[i], bounds[i + 1], 5, min_seq, icmp,
                            &part, nullptr)
                    .ok());
    ExpectInRange(part, bounds[i], bounds[i + 1], icmp);
    split_out.insert(split_out.end(), part.begin(), part.end());
  }
  SortRecs(&split_out, icmp);
  ExpectStrictlyOrdered(split_out, icmp);
  std::set<SequenceNumber> snap_set;
  snap_set.insert(UINT64_MAX);
  if (min_seq != UINT64_MAX) {
    snap_set.insert(min_seq);
    snap_set.insert(min_seq + 1);
    if (min_seq < newest_sequence) {
      const SequenceNumber span = newest_sequence - min_seq;
      for (int i = 0; i < 16; ++i) {
        snap_set.insert(min_seq + rnd.Uniform(static_cast<int>(span + 1)));
      }
    }
  }
  const std::vector<SequenceNumber> snaps(snap_set.begin(), snap_set.end());
  ExpectSameVisible(in, ref, users, snaps, BytewiseComparator());
  ExpectSameVisible(in, split_out, users, snaps, BytewiseComparator());
}

TEST(TombstoneGc, DropsExactDuplicateInternalKey) {
  InternalKeyComparator icmp(BytewiseComparator());
  std::vector<Rec> in = {
      MakeRec("a", 200, kTypeValue, "va"), MakeRec("a", 200, kTypeValue, "va"),
      MakeRec("b", 150, kTypeValue, "vb"), MakeRec("b", 150, kTypeValue, "vb"),
      MakeRec("c", 120, kTypeValue, "vc"), MakeRec("c", 120, kTypeValue, "vc"),
  };
  const std::string lower = MakeRec("a", 200, kTypeValue, "").ikey;
  const std::string upper = MakeRec("c", 100, kTypeValue, "").ikey;
  std::vector<Rec> out;
  ASSERT_TRUE(CompactRecs(in, lower, upper, 0, 50, icmp, &out, nullptr).ok());
  ASSERT_EQ(out.size(), 3u);
  EXPECT_EQ(out[0].ikey, in[0].ikey);
  EXPECT_EQ(out[1].ikey, in[2].ikey);
  EXPECT_EQ(out[2].ikey, in[4].ikey);
}

TEST(TombstoneGc, RandomModelFixedSeeds) {
  for (uint32_t seed = 1; seed <= 64; ++seed) {
    CheckRandomSeed(seed * 7919, 32, 1000);
  }
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
