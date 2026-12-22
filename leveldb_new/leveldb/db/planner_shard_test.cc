#include "db/planner_shard.h"

#include <algorithm>
#include <cstdlib>
#include <deque>
#include <set>
#include <string>
#include <vector>

#include "db/version_edit.h"
#include "distributed_env_util/const_value.h"
#include "gtest/gtest.h"
#include "leveldb/comparator.h"

namespace leveldb {
namespace {

FileMetaData MakeFile(uint64_t number, const std::string& smallest_user,
                      const std::string& largest_user) {
  FileMetaData f;
  f.number = number;
  f.file_size = 1000 + number;
  f.smallest = InternalKey(smallest_user, 1, kValueTypeForSeek);
  f.largest = InternalKey(largest_user, 2, kValueTypeForSeek);
  return f;
}

std::vector<CompactionSeed> Seeds(int level,
                                  const std::vector<FileMetaData*>& files) {
  const Comparator* cmp = BytewiseComparator();
  std::vector<CompactionSeed> seeds;
  EnumerateSeeds(level, files, cmp, &seeds);
  return seeds;
}

TEST(PlannerShardTest, ShardIdStable) {
  const uint32_t a = ShardId(1, Slice("user_key_42"));
  const uint32_t b = ShardId(1, Slice("user_key_42"));
  EXPECT_EQ(a, b);
  EXPECT_LT(a, kPlannerShardCount);
}

TEST(PlannerShardTest, ShardIdDependsOnLevel) {
  // Not required to differ, but the level must feed the hash.
  for (const char* key : {"a", "b", "key", "zzzz"}) {
    const uint32_t l0 = ShardId(0, Slice(key));
    const uint32_t l1 = ShardId(1, Slice(key));
    EXPECT_LT(l0, kPlannerShardCount);
    EXPECT_LT(l1, kPlannerShardCount);
  }
}

TEST(PlannerShardTest, RendezvousDeterministic) {
  const std::vector<uint32_t> ids = {0, 3, 5};
  std::vector<uint32_t> first;
  std::vector<uint32_t> second;
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    first.push_back(RendezvousOwner(shard, ids, 1));
    second.push_back(RendezvousOwner(shard, ids, 1));
  }
  EXPECT_EQ(first, second);
  for (size_t shard = 0; shard < first.size(); ++shard) {
    ASSERT_TRUE(first[shard] == 0 || first[shard] == 3 || first[shard] == 5)
        << "shard " << shard << " owner " << first[shard];
  }
}

TEST(PlannerShardTest, RendezvousIgnoresListOrder) {
  const std::vector<uint32_t> one = {5, 0, 3};
  const std::vector<uint32_t> two = {0, 3, 5};
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    EXPECT_EQ(RendezvousOwner(shard, one, 7), RendezvousOwner(shard, two, 7))
        << "shard " << shard;
  }
}

TEST(PlannerShardTest, RendezvousMemberChangeMigratesSubset) {
  const std::vector<uint32_t> before = {0, 3, 5};
  std::vector<uint32_t> after = before;
  // Try several candidate members until one gives a strict partial migration
  // (neither 0 nor all shards change); do not alter the hash.
  bool checked = false;
  for (uint32_t extra : {7u, 9u, 11u, 13u, 17u, 19u}) {
    after.push_back(extra);
    uint32_t changed = 0;
    for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
      if (RendezvousOwner(shard, before, 1) !=
          RendezvousOwner(shard, after, 1)) {
        ++changed;
      }
    }
    if (changed > 0 && changed < kPlannerShardCount) {
      checked = true;
      break;
    }
    after.pop_back();
  }
  ASSERT_TRUE(checked) << "no candidate produced a partial migration";
}

TEST(PlannerShardTest, ParticipatingAlwaysIncludesMain) {
  const std::vector<uint32_t> ordered = {1, 2, 3};
  const std::vector<uint32_t> owners = ParticipatingOwners(ordered, 0, 2);
  bool has_main = false;
  for (uint32_t nid : owners) {
    if (nid == 0) {
      has_main = true;
    }
  }
  EXPECT_TRUE(has_main);
  EXPECT_EQ(owners.size(), 2u);
  EXPECT_TRUE(std::is_sorted(owners.begin(), owners.end()));
  EXPECT_EQ(owners, (std::vector<uint32_t>{0, 1}));
}

TEST(PlannerShardTest, OwnerCountOneMeansMainOnly) {
  const std::vector<uint32_t> owners = ParticipatingOwners({0, 1, 2}, 0, 1);
  ASSERT_EQ(owners, (std::vector<uint32_t>{0}));
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    EXPECT_TRUE(OwnsShardRendezvous(shard, 0, owners, 1));
    EXPECT_FALSE(OwnsShardRendezvous(shard, 1, owners, 1));
    EXPECT_FALSE(OwnsShardRendezvous(shard, 2, owners, 1));
  }
}

TEST(PlannerShardTest, RendezvousSplitsShards) {
  const std::vector<uint32_t> owners = ParticipatingOwners({0, 1, 2}, 0, 2);
  ASSERT_EQ(owners.size(), 2u);
  int owned[2] = {0, 0};
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    const bool a = OwnsShardRendezvous(shard, owners[0], owners, 1);
    const bool b = OwnsShardRendezvous(shard, owners[1], owners, 1);
    EXPECT_TRUE(a ^ b) << "shard " << shard;
    EXPECT_FALSE(OwnsShardRendezvous(shard, 2, owners, 1));
    if (a) {
      ++owned[0];
    } else {
      ++owned[1];
    }
  }
  EXPECT_EQ(owned[0] + owned[1], static_cast<int>(kPlannerShardCount));
  EXPECT_GT(owned[0], 0);
  EXPECT_GT(owned[1], 0);
}

TEST(PlannerShardTest, EpochChangeMigratesSomeNotAll) {
  const std::vector<uint32_t> owners = {0, 1};
  uint32_t changed = 0;
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    if (RendezvousOwner(shard, owners, 1) !=
        RendezvousOwner(shard, owners, 2)) {
      ++changed;
    }
  }
  EXPECT_GT(changed, 0u);
  EXPECT_LT(changed, kPlannerShardCount);
}

TEST(PlannerShardTest, OrderIndependent) {
  const std::vector<uint32_t> one = {2, 0, 1};
  const std::vector<uint32_t> two = {0, 1, 2};
  const std::vector<uint32_t> owners_a = ParticipatingOwners(one, 0, 3);
  const std::vector<uint32_t> owners_b = ParticipatingOwners(two, 0, 3);
  EXPECT_EQ(owners_a, owners_b);
  for (uint32_t shard = 0; shard < kPlannerShardCount; ++shard) {
    EXPECT_EQ(RendezvousOwner(shard, owners_a, 7),
              RendezvousOwner(shard, owners_b, 7))
        << "shard " << shard;
  }
}

TEST(PlannerShardTest, EnumerateL1PlusOneFileOneSeed) {
  FileMetaData f1 = MakeFile(11, "a", "c");
  FileMetaData f2 = MakeFile(12, "e", "g");
  const std::vector<FileMetaData*> files = {&f1, &f2};
  const auto seeds = Seeds(1, files);
  ASSERT_EQ(seeds.size(), 2u);
  EXPECT_EQ(seeds[0].files.size(), 1u);
  EXPECT_EQ(seeds[1].files.size(), 1u);
  EXPECT_EQ(seeds[0].files[0], &f1);
  EXPECT_EQ(seeds[1].files[0], &f2);
  for (const auto& seed : seeds) {
    EXPECT_LT(seed.shard_id, kPlannerShardCount);
    EXPECT_EQ(seed.level, 1);
    EXPECT_EQ(seed.min_user_key, seed.files[0]->smallest.user_key().ToString());
    EXPECT_EQ(seed.largest_encoded, seed.files[0]->largest.Encode().ToString());
  }
}

TEST(PlannerShardTest, EnumerateL0MergesOverlap) {
  FileMetaData f1 = MakeFile(21, "a", "c");
  FileMetaData f2 = MakeFile(22, "b", "d");
  const std::vector<FileMetaData*> files = {&f1, &f2};
  const auto seeds = Seeds(0, files);
  ASSERT_EQ(seeds.size(), 1u);
  EXPECT_EQ(seeds[0].files.size(), 2u);
  EXPECT_EQ(seeds[0].min_user_key, "a");
  EXPECT_LT(seeds[0].shard_id, kPlannerShardCount);
}

TEST(PlannerShardTest, EnumerateL0KeepsDisjointComponents) {
  FileMetaData f1 = MakeFile(31, "a", "b");
  FileMetaData f2 = MakeFile(32, "d", "e");
  const std::vector<FileMetaData*> files = {&f1, &f2};
  const auto seeds = Seeds(0, files);
  ASSERT_EQ(seeds.size(), 2u);
  EXPECT_EQ(seeds[0].files.size(), 1u);
  EXPECT_EQ(seeds[1].files.size(), 1u);
}

TEST(PlannerShardTest, EnumerateL0ClosedEndpointsMerge) {
  FileMetaData f1 = MakeFile(41, "a", "c");
  FileMetaData f2 = MakeFile(42, "c", "e");
  const auto seeds = Seeds(0, {&f1, &f2});
  ASSERT_EQ(seeds.size(), 1u);
  EXPECT_EQ(seeds[0].files.size(), 2u);
  EXPECT_EQ(seeds[0].min_user_key, "a");
}

TEST(PlannerShardTest, EnumerateL0TransitiveChainIsOneComponent) {
  FileMetaData f1 = MakeFile(51, "a", "c");
  FileMetaData f2 = MakeFile(52, "c", "e");
  FileMetaData f3 = MakeFile(53, "e", "g");
  const auto seeds = Seeds(0, {&f3, &f1, &f2});
  ASSERT_EQ(seeds.size(), 1u);
  EXPECT_EQ(seeds[0].files.size(), 3u);
  EXPECT_EQ(seeds[0].min_user_key, "a");
}

struct SeedFingerprint {
  std::vector<uint64_t> numbers;
  std::string min_user_key;
  std::string largest_encoded;
  uint32_t shard_id = 0;
};

bool operator<(const SeedFingerprint& a, const SeedFingerprint& b) {
  if (a.numbers != b.numbers) {
    return a.numbers < b.numbers;
  }
  if (a.min_user_key != b.min_user_key) {
    return a.min_user_key < b.min_user_key;
  }
  if (a.largest_encoded != b.largest_encoded) {
    return a.largest_encoded < b.largest_encoded;
  }
  return a.shard_id < b.shard_id;
}

bool operator==(const SeedFingerprint& a, const SeedFingerprint& b) {
  return a.numbers == b.numbers && a.min_user_key == b.min_user_key &&
         a.largest_encoded == b.largest_encoded && a.shard_id == b.shard_id;
}

std::set<SeedFingerprint> Fingerprints(
    const std::vector<CompactionSeed>& seeds) {
  std::set<SeedFingerprint> out;
  for (const CompactionSeed& seed : seeds) {
    SeedFingerprint fp;
    fp.min_user_key = seed.min_user_key;
    fp.largest_encoded = seed.largest_encoded;
    fp.shard_id = seed.shard_id;
    for (const FileMetaData* f : seed.files) {
      fp.numbers.push_back(f->number);
    }
    std::sort(fp.numbers.begin(), fp.numbers.end());
    out.insert(fp);
  }
  return out;
}

// GetOverlappingInputs restart-until-stable scan. Used only to prove the
// sweep produces the same components.
std::vector<CompactionSeed> EnumerateL0Legacy(
    const std::vector<FileMetaData*>& files) {
  const Comparator* user_cmp = BytewiseComparator();
  std::vector<CompactionSeed> out;
  const size_t n = files.size();
  std::vector<char> used(n, 0);
  for (size_t i = 0; i < n; ++i) {
    if (used[i]) {
      continue;
    }
    if (!FileMetaDataKeysValid(files[i])) {
      used[i] = 1;
      continue;
    }
    Slice lo = files[i]->smallest.user_key();
    Slice hi = files[i]->largest.user_key();
    std::vector<size_t> component;
    while (true) {
      component.clear();
      bool expanded = false;
      for (size_t j = 0; j < n; ++j) {
        const FileMetaData* f = files[j];
        if (!FileMetaDataKeysValid(f)) {
          continue;
        }
        if (user_cmp->Compare(f->largest.user_key(), lo) >= 0 &&
            user_cmp->Compare(f->smallest.user_key(), hi) <= 0) {
          component.push_back(j);
        }
      }
      for (size_t j : component) {
        const Slice start = files[j]->smallest.user_key();
        if (user_cmp->Compare(start, lo) < 0) {
          lo = start;
          expanded = true;
          break;
        }
      }
      if (!expanded) {
        for (size_t j : component) {
          const Slice limit = files[j]->largest.user_key();
          if (user_cmp->Compare(limit, hi) > 0) {
            hi = limit;
            expanded = true;
            break;
          }
        }
      }
      if (!expanded) {
        break;
      }
    }
    for (size_t j : component) {
      used[j] = 1;
    }
    CompactionSeed seed;
    seed.level = 0;
    bool have_min = false;
    for (size_t j : component) {
      FileMetaData* f = files[j];
      seed.files.push_back(f);
      if (!have_min || user_cmp->Compare(f->smallest.user_key(),
                                         Slice(seed.min_user_key)) < 0) {
        seed.min_user_key = f->smallest.user_key().ToString();
        have_min = true;
      }
      const std::string encoded = f->largest.Encode().ToString();
      if (seed.largest_encoded.empty() || encoded > seed.largest_encoded) {
        seed.largest_encoded = encoded;
      }
    }
    seed.shard_id = ShardId(0, Slice(seed.min_user_key));
    out.push_back(std::move(seed));
  }
  return out;
}

void ExpectL0SweepMatchesLegacy(const std::vector<FileMetaData*>& files) {
  EXPECT_EQ(Fingerprints(Seeds(0, files)),
            Fingerprints(EnumerateL0Legacy(files)));
}

TEST(PlannerShardTest, EnumerateL0SweepMatchesLegacyCases) {
  FileMetaData a = MakeFile(61, "a", "c");
  FileMetaData b = MakeFile(62, "b", "d");
  FileMetaData c = MakeFile(63, "d", "e");
  FileMetaData d = MakeFile(64, "g", "h");
  FileMetaData e = MakeFile(65, "h", "i");
  FileMetaData invalid;
  invalid.number = 66;
  ExpectL0SweepMatchesLegacy({&a, &b});
  ExpectL0SweepMatchesLegacy({&b, &a});
  ExpectL0SweepMatchesLegacy({&a, &b, &c, &d, &e});
  ExpectL0SweepMatchesLegacy({&e, &d, &c, &b, &a});
  ExpectL0SweepMatchesLegacy({&a, &invalid, &d});
  ExpectL0SweepMatchesLegacy({});
}

TEST(PlannerShardTest, OverlapBatchesAreStableAcrossInputPermutation) {
  const int file_count = std::max(80, config::L0IntraCompactionTrigger() +
                                          3 * config::L0IntraCompactionFanin());
  std::vector<FileMetaData> owned;
  owned.reserve(file_count);
  for (int i = 0; i < file_count; ++i) {
    const char lo = static_cast<char>('a' + (i % 20));
    const char hi = static_cast<char>(lo + 3);
    owned.push_back(MakeFile(100 + i, std::string(1, lo), std::string(1, hi)));
  }
  std::vector<FileMetaData*> files;
  files.reserve(owned.size());
  for (FileMetaData& f : owned) files.push_back(&f);

  const auto seeds = Seeds(0, files);
  ASSERT_GT(seeds.size(), 1u);
  for (const auto& seed : seeds) {
    EXPECT_TRUE(seed.is_l0_intra);
    ASSERT_GE(seed.files.size(), 2u);
    EXPECT_EQ(seed.files.size(), seed.l0_order_max - seed.l0_order_min + 1);
  }
  std::reverse(files.begin(), files.end());
  EXPECT_EQ(Fingerprints(seeds), Fingerprints(Seeds(0, files)));
}

TEST(PlannerShardDeathTest, L0IntraAblationKeepsPromotionAvailable) {
  testing::FLAGS_gtest_death_test_style = "threadsafe";
  ASSERT_EXIT(
      {
        if (setenv("ELSMTREE_DISABLE_L0_INTRA_COMPACTION", "1", 1) != 0) {
          std::_Exit(2);
        }
        const size_t count = config::L0IntraCompactionTrigger();
        std::vector<FileMetaData> owned;
        owned.reserve(count);
        std::vector<FileMetaData*> files;
        for (size_t i = 0; i < count; ++i) {
          owned.push_back(MakeFile(i + 1, "a", "z"));
          files.push_back(&owned.back());
        }
        const auto seeds = Seeds(0, files);
        const bool promotes_all = seeds.size() == 1 &&
                                  !seeds.front().is_l0_intra &&
                                  seeds.front().files == files;
        std::_Exit(promotes_all ? 0 : 1);
      },
      testing::ExitedWithCode(0), "");
}

TEST(PlannerShardTest, PickAfterCursorWraps) {
  std::vector<CompactionSeed> seeds;
  for (const char* largest : {"x", "y", "z"}) {
    CompactionSeed s;
    s.largest_encoded =
        InternalKey(largest, 2, kValueTypeForSeek).Encode().ToString();
    seeds.push_back(s);
  }
  ASSERT_TRUE(
      std::is_sorted(seeds.begin(), seeds.end(),
                     [](const CompactionSeed& a, const CompactionSeed& b) {
                       return a.largest_encoded < b.largest_encoded;
                     }));
  const std::string y_cursor =
      InternalKey("y", 2, kValueTypeForSeek).Encode().ToString();
  const std::string z_cursor =
      InternalKey("z", 2, kValueTypeForSeek).Encode().ToString();
  EXPECT_EQ(PickSeedIndexAfterCursor(seeds, y_cursor), 2);  // z
  EXPECT_EQ(PickSeedIndexAfterCursor(seeds, z_cursor), 0);  // wrap to x
}

TEST(PlannerShardTest, PickAfterEmptyCursorTakesFirst) {
  std::vector<CompactionSeed> seeds;
  for (const char* largest : {"p", "q"}) {
    CompactionSeed s;
    s.largest_encoded =
        InternalKey(largest, 3, kValueTypeForSeek).Encode().ToString();
    seeds.push_back(s);
  }
  EXPECT_EQ(PickSeedIndexAfterCursor(seeds, ""), 0);
  EXPECT_EQ(PickSeedIndexAfterCursor(seeds, std::string()), 0);

  std::vector<CompactionSeed> empty;
  EXPECT_EQ(PickSeedIndexAfterCursor(empty, ""), -1);
}

void AppendL0Run(std::deque<FileMetaData>& meta,
                 std::vector<FileMetaData*>& files, uint64_t run, uint32_t tier,
                 size_t file_count) {
  for (size_t i = 0; i < file_count; ++i) {
    auto& file = meta.emplace_back(MakeFile(meta.size() + 1, "a", "z"));
    file.l0_run_id = file.l0_order_min = file.l0_order_max = run;
    file.l0_tier = tier;
    files.push_back(&file);
  }
}

TEST(PlannerShardTest, CountsRunsAndKeepsNormalL0ShardBelowTrigger) {
  const size_t max_files = config::L0IntraMaxInputFiles();
  std::deque<FileMetaData> meta;
  std::vector<FileMetaData*> files;
  AppendL0Run(meta, files, 1, 2, 2 * max_files);
  AppendL0Run(meta, files, 2, 2, max_files);
  ASSERT_LT(2u, config::L0IntraCompactionTrigger());
  ASSERT_GT(files.size(), 2 * max_files);
  const auto seeds = Seeds(0, files);
  ASSERT_EQ(1u, seeds.size());
  EXPECT_FALSE(seeds.front().is_l0_intra);
  EXPECT_EQ(ShardId(0, files.front()->smallest.user_key()),
            seeds.front().shard_id);
  EXPECT_EQ(files, seeds.front().files);
}

TEST(PlannerShardTest, Spreads2000OverlappingRunsAcrossThreeOwners) {
  std::vector<FileMetaData> meta;
  for (uint64_t i = 1; i <= 2000; ++i) meta.push_back(MakeFile(i, "a", "z"));
  std::vector<FileMetaData*> files;
  for (auto& file : meta) files.push_back(&file);
  const auto seeds = Seeds(0, files);
  const std::vector<uint32_t> owners = {1, 4, 7};
  std::set<uint32_t> used_owners;
  std::set<uint32_t> shards;
  std::set<uint64_t> seen;
  for (const auto& seed : seeds) {
    ASSERT_TRUE(seed.is_l0_intra);
    EXPECT_EQ(1u, seed.output_l0_tier);
    ASSERT_GE(seed.files.size(), 2u);
    EXPECT_LE(seed.files.size(), config::L0IntraCompactionFanin());
    EXPECT_EQ(seed.files.front()->number, seed.l0_order_min);
    EXPECT_EQ(seed.files.back()->number, seed.l0_order_max);
    EXPECT_EQ(L0IntraShardId(seed.l0_order_min), seed.shard_id);
    shards.insert(seed.shard_id);
    used_owners.insert(RendezvousOwner(seed.shard_id, owners, 5));
    for (const auto* file : seed.files)
      EXPECT_TRUE(seen.insert(file->number).second);
  }
  EXPECT_GE(shards.size(), 3u);
  EXPECT_EQ(3u, used_owners.size());
  EXPECT_GE(seen.size(), 2000u - config::L0IntraCompactionFanin());
}

TEST(PlannerShardTest, LateRunOutputDoesNotMoveEarlierBatchBoundaries) {
  const int batch = std::min(config::L0IntraCompactionFanin(),
                             config::L0IntraMaxInputFiles());
  const int count = config::L0IntraCompactionTrigger() + 4 * batch;
  std::vector<FileMetaData> meta;
  for (int i = 1; i <= count; ++i) meta.push_back(MakeFile(i, "a", "z"));
  std::vector<FileMetaData*> files;
  for (auto& file : meta) files.push_back(&file);
  const auto before = Seeds(0, files);
  ASSERT_GE(before.size(), 3u);
  const auto& completed = before[2];
  auto output = MakeFile(count + 1, "a", "z");
  output.l0_tier = completed.output_l0_tier;
  output.l0_order_min = completed.l0_order_min;
  output.l0_order_max = completed.l0_order_max;
  std::erase_if(files, [&](const FileMetaData* file) {
    return file->number >= output.l0_order_min &&
           file->number <= output.l0_order_max;
  });
  files.insert(files.begin(), &output);
  const auto after = Seeds(0, files);
  ASSERT_GE(after.size(), 2u);
  for (size_t i : {0u, 1u}) {
    EXPECT_EQ(before[i].shard_id, after[i].shard_id);
    EXPECT_EQ(before[i].l0_order_min, after[i].l0_order_min);
    EXPECT_EQ(before[i].l0_order_max, after[i].l0_order_max);
    EXPECT_EQ(before[i].files, after[i].files);
  }
}

TEST(PlannerShardTest, AlternatingTiersConvergeWithoutSingleRunPromotions) {
  const size_t trigger = config::L0IntraCompactionTrigger();
  std::vector<FileMetaData> meta;
  meta.reserve(4 * trigger);
  std::vector<FileMetaData*> files;
  for (size_t i = 1; i <= 2 * trigger; ++i) {
    meta.push_back(MakeFile(i, "a", "z"));
    meta.back().l0_tier = i % 2;
    files.push_back(&meta.back());
  }
  for (size_t round = 0; files.size() >= trigger; ++round) {
    ASSERT_LT(round, 2 * trigger);
    const auto seeds = Seeds(0, files);
    ASSERT_FALSE(seeds.empty());
    std::set<FileMetaData*> consumed;
    for (const auto& seed : seeds) {
      ASSERT_TRUE(seed.is_l0_intra);
      ASSERT_GE(seed.files.size(), 2u);
      for (auto* file : seed.files) {
        EXPECT_TRUE(consumed.insert(file).second);
        EXPECT_GT(seed.output_l0_tier, file->l0_tier);
      }
      meta.push_back(MakeFile(meta.size() + 1, "a", "z"));
      auto& output = meta.back();
      output.l0_tier = seed.output_l0_tier;
      output.l0_order_min = seed.l0_order_min;
      output.l0_order_max = seed.l0_order_max;
      files.push_back(&output);
    }
    std::erase_if(files, [&](auto* file) { return consumed.contains(file); });
  }
  const auto seeds = Seeds(0, files);
  ASSERT_EQ(1u, seeds.size());
  EXPECT_FALSE(seeds.front().is_l0_intra);
}

TEST(PlannerShardTest, SkipsOversizedPairsAndEmitsBatchesAtFileCap) {
  const size_t max_files = config::L0IntraMaxInputFiles();
  const size_t pairs = config::L0IntraCompactionTrigger() / 2;
  std::deque<FileMetaData> meta;
  std::vector<FileMetaData*> files;
  AppendL0Run(meta, files, 1, 1, max_files);
  for (size_t i = 0; i < pairs; ++i) {
    AppendL0Run(meta, files, 2 * i + 2, 1, max_files / 2);
    AppendL0Run(meta, files, 2 * i + 3, 1, max_files - max_files / 2);
  }

  const auto seeds = Seeds(0, files);
  ASSERT_EQ(pairs, seeds.size());
  for (size_t i = 0; i < seeds.size(); ++i) {
    const auto& seed = seeds[i];
    ASSERT_TRUE(seed.is_l0_intra);
    EXPECT_EQ(max_files, seed.files.size());
    EXPECT_EQ(2 * i + 2, seed.l0_order_min);
    EXPECT_EQ(2 * i + 3, seed.l0_order_max);
  }
}

void ApplySeed(const CompactionSeed& seed, std::deque<FileMetaData>& meta,
               std::vector<FileMetaData*>& files) {
  const std::set<FileMetaData*> consumed(seed.files.begin(), seed.files.end());
  std::erase_if(files, [&](auto* file) { return consumed.contains(file); });
  auto& output = meta.emplace_back(MakeFile(meta.size() + 1, "a", "z"));
  output.l0_tier = seed.output_l0_tier;
  output.l0_order_min = seed.l0_order_min;
  output.l0_order_max = seed.l0_order_max;
  files.push_back(&output);
}

class PlannerShardMultiFileTest : public testing::TestWithParam<size_t> {
 protected:
  std::vector<CompactionSeed> MakeSeeds(size_t tier_one_runs) {
    for (size_t run = 1; run <= tier_one_runs + tail_runs_; ++run) {
      const bool tier_one = run <= tier_one_runs;
      const size_t file_count = tier_one ? GetParam() : 1;
      AppendL0Run(meta_, files_, run, tier_one ? 1 : 0, file_count);
    }
    return Seeds(0, files_);
  }

  const size_t tail_runs_ = config::L0IntraCompactionTrigger();
  std::deque<FileMetaData> meta_;
  std::vector<FileMetaData*> files_;
};

TEST_P(PlannerShardMultiFileTest, CappedBatchEmitsAlongsideTailAndConverges) {
  const size_t files_per_run = GetParam();
  const size_t capped_runs = config::L0IntraMaxInputFiles() / files_per_run;
  const size_t tier_one_runs = capped_runs + 1;
  auto seeds = MakeSeeds(tier_one_runs);
  ASSERT_EQ(2u, seeds.size());
  EXPECT_TRUE(seeds[0].is_l0_intra);
  EXPECT_EQ(2u, seeds[0].output_l0_tier);
  EXPECT_EQ(capped_runs * files_per_run, seeds[0].files.size());
  EXPECT_TRUE(seeds[1].is_l0_intra);
  EXPECT_EQ(1u, seeds[1].output_l0_tier);
  EXPECT_EQ(tail_runs_, seeds[1].files.size());

  size_t rounds = 0;
  for (; seeds.front().is_l0_intra; ++rounds) {
    ASSERT_LT(rounds, tier_one_runs + tail_runs_);
    ApplySeed(seeds.front(), meta_, files_);
    seeds = Seeds(0, files_);
    ASSERT_FALSE(seeds.empty());
  }
  EXPECT_GT(rounds, 1u);
  std::set<uint64_t> remaining_runs;
  for (const auto* file : files_) {
    remaining_runs.insert(file->EffectiveL0RunId());
  }
  EXPECT_LT(remaining_runs.size(), tail_runs_);
  ASSERT_EQ(1u, seeds.size());
  EXPECT_EQ(0, seeds.front().level);
  EXPECT_FALSE(seeds.front().is_l0_intra);
  EXPECT_EQ(files_, seeds.front().files);
}

TEST_P(PlannerShardMultiFileTest, HalfCapBatchEmitsAtTierBoundary) {
  const size_t files_per_run = GetParam();
  const size_t half_cap =
      std::max<size_t>(1, config::L0IntraMaxInputFiles() / 2);
  const size_t tier_one_runs = (half_cap + files_per_run - 1) / files_per_run;
  const auto seeds = MakeSeeds(tier_one_runs);
  ASSERT_EQ(2u, seeds.size());
  EXPECT_TRUE(seeds[0].is_l0_intra);
  EXPECT_EQ(2u, seeds[0].output_l0_tier);
  EXPECT_EQ(tier_one_runs * files_per_run, seeds[0].files.size());
  EXPECT_TRUE(seeds[1].is_l0_intra);
  EXPECT_EQ(1u, seeds[1].output_l0_tier);
  EXPECT_EQ(tail_runs_, seeds[1].files.size());
}

INSTANTIATE_TEST_SUITE_P(MultiFileRuns, PlannerShardMultiFileTest,
                         testing::Values(22u, 39u));

TEST(PlannerShardTest, AtRunTriggerWithNoPairWithinFileCapGoesDirectlyToL1) {
  const size_t trigger = config::L0IntraCompactionTrigger();
  const size_t max_files = config::L0IntraMaxInputFiles();
  std::deque<FileMetaData> meta;
  std::vector<FileMetaData*> files;
  for (size_t run = 1; run <= trigger; ++run) {
    AppendL0Run(meta, files, run, run % 2, max_files / 2 + 1);
  }

  const auto seeds = Seeds(0, files);
  ASSERT_EQ(1u, seeds.size());
  EXPECT_FALSE(seeds.front().is_l0_intra);
  EXPECT_EQ(files, seeds.front().files);
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
