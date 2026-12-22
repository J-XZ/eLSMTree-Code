#include "db/l0_bloom.h"

#include <cstdio>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "db/db_impl.h"
#include "db/memtable.h"
#include "db/version_edit.h"
#include "db/write_batch_internal.h"
#include "gtest/gtest.h"
#include "leveldb/write_batch.h"
#include "util/testutil.h"

namespace leveldb {
namespace {

const Comparator* const kUserComparator = BytewiseComparator();

TEST(L0BloomTest, RewrittenBlocksWithOneBitmapUseWholeFileMode) {
  const auto bitmap = L0BloomBitmap::BuildFromKeys({"a", "c", "e", "g"});
  const auto holder = BuildL0OutputBloom(
      {{"a", "c", 0, nullptr, bitmap}, {"e", "g", 0, nullptr, bitmap}},
      kUserComparator);
  ASSERT_TRUE(holder);
  L0BloomPb pb;
  ASSERT_TRUE(holder->ToPb(&pb));
  EXPECT_EQ(1, pb.bitmaps_size());
  EXPECT_EQ(0, pb.spans_size());
  for (const auto* key : {"a", "c", "e", "g"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  EXPECT_FALSE(holder->MayContain("b", kUserComparator));
  EXPECT_FALSE(holder->MayContain("f", kUserComparator));
}

TEST(L0BloomTest, MixedOutputCoalescesAdjacentIdenticalBitmaps) {
  const auto rewritten = L0BloomBitmap::BuildFromKeys({"a", "c", "e", "g"});
  const auto reused = L0BloomHolder::FromKeys({"j", "l", "n", "p"});
  const auto holder = BuildL0OutputBloom({{"a", "c", 0, nullptr, rewritten},
                                          {"e", "g", 0, nullptr, rewritten},
                                          {"j", "l", 17, reused, nullptr},
                                          {"n", "p", 17, reused, nullptr}},
                                         kUserComparator);
  ASSERT_TRUE(holder);
  L0BloomPb pb;
  ASSERT_TRUE(holder->ToPb(&pb));
  ASSERT_EQ(2, pb.spans_size());
  EXPECT_EQ("a", pb.spans(0).min_user_key());
  EXPECT_EQ("g", pb.spans(0).max_user_key());
  EXPECT_EQ(17u, pb.spans(1).source_file_number());
  EXPECT_EQ("j", pb.spans(1).min_user_key());
  EXPECT_EQ("p", pb.spans(1).max_user_key());
  for (const auto* key : {"a", "c", "e", "g", "j", "l", "n", "p"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  for (const auto* key : {"b", "f", "h", "k", "o"}) {
    EXPECT_FALSE(holder->MayContain(key, kUserComparator)) << key;
  }
}

TEST(L0BloomTest, PureReuseKeepsIndependentSourceFalsePositiveRates) {
  constexpr int kKeysPerSst = 3072;
  const auto key = [](char prefix, int i) {
    char buf[8];
    std::snprintf(buf, sizeof(buf), "%c%05d", prefix, i);
    return std::string(buf);
  };
  std::vector<std::string> a;
  std::vector<std::string> b;
  for (int i = 0; i < kKeysPerSst; ++i) {
    a.push_back(key('a', 2 * i));
    b.push_back(key('b', 2 * i));
  }
  const auto left = L0BloomHolder::FromKeys(a);
  const auto right = L0BloomHolder::FromKeys(b);
  const auto holder =
      BuildL0OutputBloom({{a.front(), a.back(), 17, left, nullptr},
                          {b.front(), b.back(), 18, right, nullptr}},
                         kUserComparator);
  ASSERT_TRUE(holder);
  L0BloomPb pb;
  ASSERT_TRUE(holder->ToPb(&pb));
  ASSERT_EQ(2, pb.spans_size());
  EXPECT_EQ(0, pb.bitmaps_size());
  for (int i = 0; i < kKeysPerSst; ++i) {
    ASSERT_TRUE(holder->MayContain(a[i], kUserComparator)) << a[i];
    ASSERT_TRUE(holder->MayContain(b[i], kUserComparator)) << b[i];
  }
  for (char prefix : {'a', 'b'}) {
    int false_positives = 0;
    for (int i = 0; i < kKeysPerSst - 1; ++i) {
      false_positives +=
          holder->MayContain(key(prefix, 2 * i + 1), kUserComparator);
    }
    EXPECT_LE(false_positives, kKeysPerSst * 2 / 100) << prefix;
  }
}

TEST(L0BloomTest, RepeatedReuseKeepsLeafBitmapsWithoutRetainingParentHolders) {
  const auto bitmap = L0BloomBitmap::BuildFromKeys({"a", "c"});
  auto holder = BuildL0OutputBloom(
      {{"a", "c", 0, nullptr, bitmap},
       {"x", "z", 7, L0BloomHolder::FromKeys({"x", "z"}), nullptr}},
      kUserComparator);
  for (uint64_t file = 20; file < 30; ++file) {
    ASSERT_TRUE(holder);
    auto parent = holder;
    std::weak_ptr<const L0BloomHolder> parent_ref = parent;
    holder = BuildL0OutputBloom(
        {{"a", "c", file, holder, nullptr}, {"x", "z", file, holder, nullptr}},
        kUserComparator);
    ASSERT_TRUE(holder);
    L0BloomPb pb;
    ASSERT_TRUE(holder->ToPb(&pb));
    const auto decoded =
        L0BloomHolder::FromPb(pb, kUserComparator, [&](uint64_t number) {
          EXPECT_EQ(file, number);
          return number == file ? parent : nullptr;
        });
    ASSERT_TRUE(decoded);
    parent.reset();
    EXPECT_TRUE(parent_ref.expired());
    std::vector<L0BloomSpan> spans;
    holder->AppendLeafSpansForRange("a", "c", file + 1, kUserComparator,
                                    &spans);
    ASSERT_EQ(1u, spans.size());
    EXPECT_EQ(bitmap, spans[0].bitmap);
    for (const auto* key : {"a", "c", "x", "z"}) {
      EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
      EXPECT_TRUE(decoded->MayContain(key, kUserComparator)) << key;
    }
    EXPECT_FALSE(holder->MayContain("b", kUserComparator));
    EXPECT_FALSE(holder->MayContain("y", kUserComparator));
    EXPECT_FALSE(decoded->MayContain("b", kUserComparator));
    EXPECT_FALSE(decoded->MayContain("y", kUserComparator));
  }
}

TEST(L0BloomTest, MissingSourceKeepsItsInclusiveBoundsConservative) {
  const auto rewritten = L0BloomBitmap::BuildFromKeys({"a", "c"});
  const auto holder = BuildL0OutputBloom(
      {{"a", "c", 0, nullptr, rewritten}, {"x", "z", 31, nullptr, nullptr}},
      kUserComparator);
  ASSERT_TRUE(holder);
  for (const auto* key : {"a", "c", "x", "y", "z"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  EXPECT_FALSE(holder->MayContain("b", kUserComparator));
  EXPECT_FALSE(holder->MayContain("w", kUserComparator));
  EXPECT_FALSE(BuildL0OutputBloom({}, kUserComparator));
}

TEST(L0BloomTest, SubcompactionOutputLevelRoundTrip) {
  for (const auto [input_level, output_level] :
       {std::pair{0, 0}, std::pair{0, 1}, std::pair{2, 3}}) {
    SubCompactionMeta local(input_level);
    EXPECT_EQ(input_level + 1, local.output_level);
    local.output_level = output_level;
    DoSubCompactionArg arg;
    SubCompactionMeta2DoSubCompactionArg(local, &arg);
    DoSubCompactionArg parsed;
    ASSERT_TRUE(parsed.ParseFromString(arg.SerializeAsString()));
    SubCompactionMeta remote;
    DoSubCompactionArg2SubCompactionMeta(parsed, &remote);
    EXPECT_EQ(input_level, remote.input_level);
    EXPECT_EQ(output_level, remote.output_level);
  }
}

TEST(L0BloomTest, SubcompactionReplyCapLeavesOmittedBlocksConservative) {
  bloom raw{};
  ASSERT_EQ(0, bloom_init2(&raw, 400000, config::kL0BloomDefaultFpr));
  bloom_add(&raw, "a", 1);
  bloom_add(&raw, "b", 1);
  bloom_add(&raw, "d", 1);
  const auto bitmap = L0BloomBitmap::FromRawBloom(&raw);
  ASSERT_TRUE(bitmap);
  SubCompactionRet local;
  local.output_data_blocks.resize(4);
  local.rewritten_bloom_chunks = {
      {0, 2, bitmap}, {2, 3, bitmap}, {3, 4, bitmap}};
  DoSubCompactionReply base;
  for (size_t i = 0; i < local.output_data_blocks.size(); ++i) {
    base.add_block_handle_list_list();
  }
  DoSubCompactionReply reply;
  SubCompactionRet2DoSubCompactionReply(local, &reply);
  ASSERT_EQ(2, reply.rewritten_bloom_chunks_size());
  EXPECT_LE(reply.ByteSizeLong() - base.ByteSizeLong(),
            kMaxWireL0BloomBytesPerEdit);

  auto* malformed = reply.add_rewritten_bloom_chunks();
  malformed->set_block_begin(3);
  malformed->set_block_end(5);
  ASSERT_TRUE(
      L0BloomBitmap::BuildFromKeys({"m"})->ToPb(malformed->mutable_bitmap()));
  DoSubCompactionReply parsed;
  ASSERT_TRUE(parsed.ParseFromString(reply.SerializeAsString()));
  SubCompactionRet remote;
  DoSubCompactionReply2SubCompactionRet(parsed, remote);
  ASSERT_EQ(2u, remote.rewritten_bloom_chunks.size());
  EXPECT_EQ(0u, remote.rewritten_bloom_chunks[0].block_begin);
  EXPECT_EQ(2u, remote.rewritten_bloom_chunks[0].block_end);
  EXPECT_EQ(2u, remote.rewritten_bloom_chunks[1].block_begin);
  EXPECT_EQ(3u, remote.rewritten_bloom_chunks[1].block_end);
  const auto holder = BuildL0OutputBloom(
      {{"a", "a", 0, nullptr, remote.rewritten_bloom_chunks[0].bitmap},
       {"b", "b", 0, nullptr, remote.rewritten_bloom_chunks[0].bitmap},
       {"d", "d", 0, nullptr, remote.rewritten_bloom_chunks[1].bitmap},
       {"m", "z", 0, nullptr, nullptr}},
      kUserComparator);
  ASSERT_TRUE(holder);
  for (const auto* key : {"a", "b", "d", "m", "n", "z"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  EXPECT_FALSE(holder->MayContain("c", kUserComparator));
}

TEST(L0BloomTest, RegistryKeepsAllFileNumbers) {
  L0BloomRegistry registry;
  std::vector<std::shared_ptr<const L0BloomHolder>> holders;
  for (uint64_t number = 1; number <= 2500; ++number) {
    auto holder = L0BloomHolder::FromKeys({"key-" + std::to_string(number)});
    ASSERT_TRUE(holder);
    holders.push_back(holder);
    registry.Put(number, std::move(holder));
  }
  for (uint64_t number = 1; number <= 2500; ++number) {
    const auto holder = registry.Get(number);
    ASSERT_EQ(holders[number - 1], holder);
    EXPECT_TRUE(
        holder->MayContain("key-" + std::to_string(number), kUserComparator));
    EXPECT_FALSE(holder->MayContain("absent", kUserComparator));
  }

  registry.EraseBatch({1, 2});
  EXPECT_FALSE(registry.Get(1));
  EXPECT_FALSE(registry.Get(2));
  EXPECT_EQ(holders[2048], registry.Get(2049));
  registry.PruneToLive({2049, 2500});
  for (uint64_t number = 1; number < 2500; ++number) {
    if (number == 2049) continue;
    EXPECT_FALSE(registry.Get(number)) << number;
  }
  EXPECT_EQ(holders[2048], registry.Get(2049));
  EXPECT_EQ(holders.back(), registry.Get(2500));
}

TEST(L0BloomTest, HarvestCoversValuesDeletesAndOlderSequences) {
  InternalKeyComparator cmp(kUserComparator);
  auto* mem = new MemTable(cmp);
  mem->Ref();
  WriteBatch first;
  WriteBatchInternal::SetSequence(&first, 10);
  first.Put("replaced", "old");
  first.Delete("delete-only");
  first.Put("", "empty-key");
  WriteBatch second;
  WriteBatchInternal::SetSequence(&second, 20);
  second.Put("replaced", "new");
  second.Delete("formerly-missing");

  const std::string records = WriteBatchInternal::Contents(&first).ToString() +
                              WriteBatchInternal::Contents(&second).ToString();
  const Status status = WriteBatchInternal::InsertConcatenated(records, mem);
  const auto holder = mem->BuildL0BloomHolder();
  mem->Unref();
  ASSERT_LEVELDB_OK(status);
  ASSERT_TRUE(holder);
  for (const char* key : {"replaced", "delete-only", "", "formerly-missing"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  EXPECT_FALSE(holder->MayContain("absent", kUserComparator));
}

TEST(L0BloomTest, FlushRetryKeepsReplayCoverageAndBitmapOwnership) {
  InternalKeyComparator cmp(kUserComparator);
  auto* mem = new MemTable(cmp);
  mem->Ref();
  mem->Add(1, kTypeDeletion, "replayed-delete", "");
  mem->Add(2, kTypeValue, "replayed-value", "value");
  mem->FillBloomFromRecoveredLog();
  const auto first = mem->TakeOrGetL0BloomHolder();
  const auto retry = mem->TakeOrGetL0BloomHolder();
  EXPECT_EQ(0, mem->bloom_for_memtable_->ready);
  EXPECT_EQ(nullptr, mem->bloom_for_memtable_->bf);
  mem->Unref();

  ASSERT_TRUE(first);
  EXPECT_EQ(first, retry);
  EXPECT_TRUE(retry->MayContain("replayed-delete", kUserComparator));
  EXPECT_TRUE(retry->MayContain("replayed-value", kUserComparator));
  EXPECT_FALSE(retry->MayContain("absent", kUserComparator));
}

TEST(L0BloomTest, SpansPreserveOverlapsBoundariesAndUncoveredRanges) {
  const auto bitmap = L0BloomBitmap::BuildFromKeys({"a", "m", "z"});
  const auto nested = L0BloomBitmap::BuildFromKeys({"c"});
  const auto holder = L0BloomHolder::FromSpans(
      {{"d", "e", nullptr, 0}, {"b", "c", nested, 0}, {"a", "z", bitmap, 9}},
      kUserComparator);
  ASSERT_TRUE(holder);
  for (const char* key : {"a", "c", "d", "e", "m", "z"}) {
    EXPECT_TRUE(holder->MayContain(key, kUserComparator)) << key;
  }
  EXPECT_FALSE(holder->MayContain("b", kUserComparator));
  EXPECT_FALSE(holder->MayContain("zz", kUserComparator));

  std::vector<L0BloomSpan> clipped;
  holder->AppendLeafSpansForRange("c", "f", 20, kUserComparator, &clipped);
  ASSERT_EQ(3u, clipped.size());
  EXPECT_EQ("c", clipped[0].min_user_key);
  EXPECT_EQ("f", clipped[0].max_user_key);
  EXPECT_EQ(bitmap, clipped[0].bitmap);
  EXPECT_EQ(9u, clipped[0].source_file_number);
  EXPECT_EQ(nested, clipped[1].bitmap);
  EXPECT_EQ(20u, clipped[1].source_file_number);
  EXPECT_EQ(nullptr, clipped[2].bitmap);
}

TEST(L0BloomTest, SpanCapKeepsTailAndSlicingKeepsGapsConservative) {
  const auto bitmap = L0BloomBitmap::BuildFromKeys({"00"});
  std::vector<L0BloomSpan> spans;
  for (size_t i = 0; i != 70; ++i) {
    const std::string key = (i < 10 ? "0" : "") + std::to_string(i);
    spans.push_back({key, key, bitmap, 0});
  }
  const auto holder =
      L0BloomHolder::FromSpans(std::move(spans), kUserComparator);
  ASSERT_TRUE(holder);
  EXPECT_TRUE(holder->MayContain("00", kUserComparator));
  EXPECT_FALSE(holder->MayContain("62", kUserComparator));
  EXPECT_TRUE(holder->MayContain("63", kUserComparator));
  EXPECT_TRUE(holder->MayContain("69", kUserComparator));
  EXPECT_FALSE(holder->MayContain("70", kUserComparator));

  L0BloomPb encoded;
  ASSERT_TRUE(holder->ToPb(&encoded));
  ASSERT_EQ(64, encoded.spans_size());
  ASSERT_EQ(1, encoded.bitmaps_size());
  EXPECT_EQ(-2, encoded.spans(63).bitmap_index());

  std::vector<L0BloomSpan> clipped;
  holder->AppendLeafSpansForRange("00", "01", 7, kUserComparator, &clipped);
  const auto output =
      L0BloomHolder::FromSpans(std::move(clipped), kUserComparator);
  ASSERT_TRUE(output);
  EXPECT_TRUE(output->MayContain("00", kUserComparator));
  EXPECT_TRUE(output->MayContain("005", kUserComparator));
}

TEST(L0BloomTest, WireSourceReferenceSharesLeafBitmaps) {
  const auto bitmap = L0BloomBitmap::BuildFromKeys({"b", "d"});
  const auto local = L0BloomBitmap::BuildFromKeys({"z"});
  const auto source = L0BloomHolder::FromBitmap(bitmap);
  const auto holder = L0BloomHolder::FromSpans(
      {{"b", "d", bitmap, 59}, {"z", "z", local, 0}}, kUserComparator);
  ASSERT_TRUE(holder);
  L0BloomPb encoded;
  ASSERT_TRUE(holder->ToPb(&encoded));
  ASSERT_EQ(1, encoded.bitmaps_size());
  ASSERT_EQ(2, encoded.spans_size());
  EXPECT_EQ(-1, encoded.spans(0).bitmap_index());
  EXPECT_EQ(59u, encoded.spans(0).source_file_number());
  const auto decoded = L0BloomHolder::FromPb(
      encoded, kUserComparator,
      [&](uint64_t number) { return number == 59 ? source : nullptr; });
  ASSERT_TRUE(decoded);
  EXPECT_TRUE(decoded->MayContain("b", kUserComparator));
  EXPECT_FALSE(decoded->MayContain("c", kUserComparator));
  std::vector<L0BloomSpan> spans;
  decoded->AppendLeafSpansForRange("b", "d", 61, kUserComparator, &spans);
  ASSERT_EQ(1u, spans.size());
  EXPECT_EQ(bitmap, spans[0].bitmap);
  EXPECT_EQ(59u, spans[0].source_file_number);

  const auto unresolved = L0BloomHolder::FromPb(encoded, kUserComparator);
  ASSERT_TRUE(unresolved);
  EXPECT_TRUE(unresolved->MayContain("c", kUserComparator));
  EXPECT_TRUE(unresolved->MayContain("z", kUserComparator));

  encoded.mutable_spans(0)->set_bitmap_index(99);
  const auto invalid_index = L0BloomHolder::FromPb(encoded, kUserComparator);
  ASSERT_TRUE(invalid_index);
  EXPECT_TRUE(invalid_index->MayContain("c", kUserComparator));
}

TEST(L0BloomTest, IncrementalWireCapAndColdSnapshot) {
  bloom raw{};
  ASSERT_EQ(0, bloom_init2(&raw, 400000, config::kL0BloomDefaultFpr));
  bloom_add(&raw, "only", 4);

  OrderedVersionEdit edit;
  FileMetaData file;
  file.smallest = file.largest = InternalKey("only", 1, kTypeDeletion);
  file.bloom_for_L0 = L0BloomHolder::FromRawBloom(&raw);
  ASSERT_TRUE(file.bloom_for_L0);
  for (uint64_t number = 1; number <= 4; ++number) {
    file.number = number;
    edit.payload.new_files_.emplace_back(number == 4 ? 1 : 0, file);
  }

  SyncVersionArg snapshot;
  snapshot.set_replica_snapshot(true);
  OrderedVersionEditToPb(edit, snapshot.mutable_ordered_edit());
  const auto& cold = snapshot.ordered_edit().payload();
  ASSERT_EQ(4, cold.new_files_size());
  for (const auto& added : cold.new_files())
    EXPECT_FALSE(added.e2().has_l0_bloom());

  SyncVersionArg incremental;
  OrderedVersionEditToPb(edit, incremental.mutable_ordered_edit(), true);
  const auto& encoded = incremental.ordered_edit().payload();
  ASSERT_EQ(4, encoded.new_files_size());
  EXPECT_TRUE(encoded.new_files(0).e2().has_l0_bloom());
  EXPECT_TRUE(encoded.new_files(1).e2().has_l0_bloom());
  EXPECT_FALSE(encoded.new_files(2).e2().has_l0_bloom());
  EXPECT_FALSE(encoded.new_files(3).e2().has_l0_bloom());
  EXPECT_LE(encoded.ByteSizeLong() - cold.ByteSizeLong(),
            kMaxWireL0BloomBytesPerEdit);

  OrderedVersionEdit decoded;
  OrderedVersionEditFromPb(incremental.ordered_edit(), &decoded);
  ASSERT_EQ(4u, decoded.payload.new_files_.size());
  const auto holder = decoded.payload.new_files_[0].second.bloom_for_L0;
  ASSERT_TRUE(holder);
  EXPECT_TRUE(holder->MayContain("only", kUserComparator));
  EXPECT_FALSE(holder->MayContain("different", kUserComparator));

  VersionEditLightPb reused = encoded;
  size_t budget = 10;
  VersionEditLightToPb(edit.payload, &reused, true, &budget);
  EXPECT_EQ(cold.SerializeAsString(), reused.SerializeAsString());
  EXPECT_EQ(10u, budget);

  FileMetaDataPb malformed = encoded.new_files(0).e2();
  auto* corrupt = malformed.mutable_l0_bloom()->mutable_bitmaps(0);
  corrupt->set_bits(corrupt->bits() + 1);
  FileMetaData result;
  FileMetaDataFromPb(malformed, &result);
  EXPECT_FALSE(result.bloom_for_L0);
  corrupt->set_entries(std::numeric_limits<uint32_t>::max());
  FileMetaDataFromPb(malformed, &result);
  EXPECT_FALSE(result.bloom_for_L0);
  corrupt->mutable_bitmap()->resize(kMaxSingleL0BloomBytes + 1);
  FileMetaDataFromPb(malformed, &result);
  EXPECT_FALSE(result.bloom_for_L0);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
