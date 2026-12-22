// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "db/version_edit.h"

#include "gtest/gtest.h"
#include "util/coding.h"
#include "util/testutil.h"

namespace leveldb {

static void TestEncodeDecode(const VersionEdit& edit) {
  std::string encoded, encoded2;
  edit.EncodeTo(&encoded);
  VersionEdit parsed;
  Status s = parsed.DecodeFrom(encoded);
  ASSERT_TRUE(s.ok()) << s.ToString();
  parsed.EncodeTo(&encoded2);
  ASSERT_EQ(encoded, encoded2);
}

TEST(VersionEditTest, EncodeDecode) {
  static const uint64_t kBig = 1ULL << 50;

  VersionEdit edit;
  for (int i = 0; i < 4; i++) {
    TestEncodeDecode(edit);
    edit.AddFile(3, kBig + 300 + i, kBig + 400 + i,
                 InternalKey("foo", kBig + 500 + i, kTypeValue),
                 InternalKey("zoo", kBig + 600 + i, kTypeDeletion));
    edit.RemoveFile(4, kBig + 700 + i);
  }

  edit.SetComparatorName("foo");
  edit.SetLogNumber(kBig + 100);
  edit.SetClientLogNumber(0, kBig + 4096);
  edit.SetClientLogNumber(1, kBig + 8192);
  edit.SetNextFile(kBig + 200);
  edit.SetLastSequence(kBig + 1000);
  TestEncodeDecode(edit);
}

TEST(VersionEditTest, LightGcMetadataRoundTrip) {
  VersionEditLight edit;
  edit.gc_meta = {uint64_t{1} << 50, 3, (uint64_t{1} << 40) + 9};
  VersionEditLightPb pb;
  VersionEditLightToPb(edit, &pb);
  ASSERT_TRUE(pb.has_gc_meta());

  VersionEditLightPb parsed;
  ASSERT_TRUE(parsed.ParseFromString(pb.SerializeAsString()));
  VersionEditLight decoded;
  VersionEditLightFromPb(parsed, &decoded);
  EXPECT_EQ(edit.gc_meta, decoded.gc_meta);

  VersionEdit manifest_edit;
  manifest_edit.gc_meta = edit.gc_meta;
  std::string encoded;
  manifest_edit.EncodeTo(&encoded);
  EXPECT_TRUE(encoded.empty());
  manifest_edit.Clear();
  EXPECT_EQ(VersionGcMeta{}, manifest_edit.gc_meta);
}

TEST(VersionEditTest, L0RunMetadataRoundTripAndLegacyEntries) {
  const InternalKey lo("a", 7, kTypeValue);
  const InternalKey hi("z", 5, kTypeValue);
  VersionEdit edit;
  edit.AddFile(0, 30, 400, lo, hi);
  FileMetaData run;
  run.number = 51;
  run.file_size = 1024;
  run.smallest = lo;
  run.largest = hi;
  run.l0_run_id = 50;
  run.l0_tier = 2;
  run.l0_order_min = uint64_t{1} << 35;
  run.l0_order_max = run.l0_order_min + 63;
  edit.AddFile(0, run);
  edit.AddFile(0, 60, 400, lo, hi);
  edit.AddFile(1, 61, 400, lo, hi);

  std::string encoded;
  edit.EncodeTo(&encoded);
  VersionEdit decoded;
  ASSERT_LEVELDB_OK(decoded.DecodeFrom(encoded));
  std::string reencoded;
  decoded.EncodeTo(&reencoded);
  EXPECT_EQ(encoded, reencoded);
  ASSERT_EQ(4u, decoded.new_files_.size());
  for (size_t index : {0u, 2u, 3u}) {
    const auto& legacy = decoded.new_files_[index].second;
    EXPECT_EQ(0u, legacy.l0_run_id);
    EXPECT_EQ(0u, legacy.l0_tier);
    EXPECT_EQ(0u, legacy.l0_order_min);
    EXPECT_EQ(0u, legacy.l0_order_max);
    EXPECT_EQ(legacy.number, legacy.EffectiveL0RunId());
    EXPECT_EQ(legacy.number, legacy.EffectiveL0OrderMax());
  }
  const auto& actual = decoded.new_files_[1].second;
  EXPECT_EQ(run.l0_run_id, actual.l0_run_id);
  EXPECT_EQ(run.l0_tier, actual.l0_tier);
  EXPECT_EQ(run.l0_order_min, actual.l0_order_min);
  EXPECT_EQ(run.l0_order_max, actual.l0_order_max);

  FileMetaDataPb proto;
  FileMetaDataToPb(actual, &proto);
  FileMetaData from_wire;
  FileMetaDataFromPb(proto, &from_wire);
  EXPECT_EQ(run.l0_run_id, from_wire.l0_run_id);
  EXPECT_EQ(run.l0_tier, from_wire.l0_tier);
  EXPECT_EQ(run.l0_order_min, from_wire.l0_order_min);
  EXPECT_EQ(run.l0_order_max, from_wire.l0_order_max);
}

TEST(VersionEditTest, RejectsUnknownTagAfterRunEntry) {
  FileMetaData file;
  file.number = 20;
  file.smallest = file.largest = InternalKey("a", 1, kTypeValue);
  file.l0_tier = 1;
  VersionEdit edit;
  edit.AddFile(0, file);
  std::string encoded;
  edit.EncodeTo(&encoded);
  PutVarint32(&encoded, 255);
  VersionEdit decoded;
  EXPECT_TRUE(decoded.DecodeFrom(encoded).IsCorruption());
}

TEST(VersionEditTest, SlotManifestMetadataRoundTrip) {
  using State = SlotAddL0ObligationState;
  constexpr uint64_t big = uint64_t{1} << 54;
  const GcVersionBoundary boundary{big + 2, big + 1, big + 3};
  SourceTableCompletion completion;
  completion.key = {4, big + 7, big + 11};
  completion.output_file_number = big + 20;
  completion.replica_config_epoch = big + 21;
  completion.slot_obligations = {
      {0, State::kPending}, {2, State::kDurable}, {9, State::kSuperseded}};
  completion.source_acked = true;
  completion.required_holders = {{4, big + 7}, {9, big + 7}};
  completion.retired_holders = {{4, big + 7}};
  const SourceTableKey pruned{4, big + 6, big + 11};

  VersionEdit edit;
  edit.SetGcVersionBoundary(boundary);
  edit.SetSourceTableCompletion(completion);
  edit.PruneSourceTableCompletion(pruned);
  TestEncodeDecode(edit);

  std::string encoded;
  edit.EncodeTo(&encoded);
  VersionEdit decoded;
  ASSERT_LEVELDB_OK(decoded.DecodeFrom(encoded));
  ASSERT_TRUE(decoded.GetGcVersionBoundary());
  EXPECT_EQ(boundary.gc_vt_seq, decoded.GetGcVersionBoundary()->gc_vt_seq);
  EXPECT_EQ(boundary.gc_prev_vt_seq,
            decoded.GetGcVersionBoundary()->gc_prev_vt_seq);
  EXPECT_EQ(boundary.gc_attempt_id,
            decoded.GetGcVersionBoundary()->gc_attempt_id);
  ASSERT_EQ(1u, decoded.SourceTableCompletions().count(completion.key));
  const auto& actual = decoded.SourceTableCompletions().at(completion.key);
  EXPECT_EQ(completion.key, actual.key);
  EXPECT_EQ(completion.output_file_number, actual.output_file_number);
  EXPECT_EQ(completion.replica_config_epoch, actual.replica_config_epoch);
  EXPECT_EQ(completion.slot_obligations, actual.slot_obligations);
  EXPECT_TRUE(actual.source_acked);
  EXPECT_EQ(completion.required_holders, actual.required_holders);
  EXPECT_EQ(completion.retired_holders, actual.retired_holders);
  EXPECT_EQ(std::set<SourceTableKey>{pruned},
            decoded.PrunedSourceTableCompletions());
  decoded.Clear();
  EXPECT_FALSE(decoded.GetGcVersionBoundary());
  EXPECT_TRUE(decoded.SourceTableCompletions().empty());
  EXPECT_TRUE(decoded.PrunedSourceTableCompletions().empty());
}

TEST(VersionEditTest, RejectsMalformedSlotManifestMetadata) {
  const auto completion_record = [](std::initializer_list<uint64_t> fields) {
    std::string payload;
    for (auto value : fields) PutVarint64(&payload, value);
    std::string record;
    PutVarint32(&record, 16);
    PutLengthPrefixedSlice(&record, payload);
    return record;
  };
  const std::string malformed[] = {
      "\x0d\x01\x01\x80",
      "\x0d\x81\x80\x80\x80\x80\x80\x80\x80\x80\x03\x01\x01",
      "\x0f\x04\x80",
      std::string("\x0f\x04\x00\x01", 4),
      completion_record({4, 0, 1, 20, 8, 0, 0, 0, 0}),
      completion_record({4, 9, 1, 20, 8, 1, 0, 3, 0, 0, 0}),
      completion_record({4, 9, 1, 20, 8, UINT32_MAX, 0, 0, 0}),
      completion_record({4, 9, 1, 20, 8, 0, 2, 0, 0}),
      completion_record({4, 9, 1, 20, 8, 0, 0, UINT32_MAX, 0}),
      completion_record({4, 9, 1, 20, 8, 0, 0, 1, 4, 0, 0}),
      completion_record({4, 9, 1, 20, 8, 0, 0, 0, 1, 4}),
      completion_record({4, 9, 1, 20, 8, 0, 0, 0, 0, 1}),
  };
  VersionEdit decoded;
  for (size_t i = 0; i < std::size(malformed); ++i) {
    SCOPED_TRACE(i);
    EXPECT_TRUE(decoded.DecodeFrom(malformed[i]).IsCorruption());
  }
}

}  // namespace leveldb
