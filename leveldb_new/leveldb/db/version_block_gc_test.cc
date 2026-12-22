#include "db/version_block_gc.h"

#include <algorithm>
#include <map>
#include <numeric>
#include <thread>

#include "distributed_env_util/distributed_env_server.h"
#include "gtest/gtest.h"
#include "util/coding.h"

namespace spdk_env {
struct BlockAllocatorGenerationTestPeer {
  static std::vector<uint64_t> Grant(BlockAllocEnvServer& allocator,
                                     leveldb::ProcessIdentity owner) {
    MallocBlocksPbArg request;
    EncodeProcessIdentity(owner, request.mutable_requester());
    MallocBlocksPbReply reply;
    allocator.MallocBlocks(request, reply);
    EXPECT_TRUE(reply.status().empty()) << reply.status();
    return {reply.blocks().begin(), reply.blocks().end()};
  }
};
}  // namespace spdk_env

namespace leveldb {
namespace {

using spdk_env::ZkMultiOp;
using spdk_env::ZkRequestPriority;
using spdk_env::ZkStatusFromRc;

struct FakeVersionBlockGcZk final : VersionBlockGcZk {
  struct Node {
    std::string data;
    int32_t version = 0;
  };
  using Nodes = std::map<std::string, Node>;

  Status EnsureParentPaths(const std::vector<std::string>& paths) override {
    for (const auto& path : paths) {
      for (size_t end = path.find('/', 1); end != std::string::npos;
           end = path.find('/', end + 1)) {
        nodes.try_emplace(path.substr(0, end));
      }
      nodes.try_emplace(path);
    }
    return Status::OK();
  }

  Status CreateNode(const std::string& path, const std::string& data,
                    ZkRequestPriority priority, int32_t* out_version) override {
    return Apply(&nodes, {ZkMultiOp::kCreate, path, -1, data}, out_version);
  }

  Status GetNode(const std::string& path, std::string* data,
                 int32_t* out_version) override {
    reads.push_back(path);
    if (stale_read_once == path) {
      stale_read_once.clear();
      if (stale_read_not_found) return ZkStatusFromRc(ZNONODE);
      data->clear();
      if (out_version != nullptr) *out_version = 0;
      return Status::OK();
    }
    const auto it = nodes.find(path);
    if (it == nodes.end()) return ZkStatusFromRc(ZNONODE);
    *data = it->second.data;
    if (out_version != nullptr) *out_version = it->second.version;
    return Status::OK();
  }

  Status Sync(const std::string& path, ZkRequestPriority) override {
    syncs.push_back(path);
    return Status::OK();
  }

  Status SetNode(const std::string& path, const std::string& data,
                 int32_t version, ZkRequestPriority priority,
                 int32_t* out_version) override {
    if (fail_set_once == path) {
      fail_set_once.clear();
      return Status::IOError("injected set failure");
    }
    auto status =
        Apply(&nodes, {ZkMultiOp::kSet, path, version, data}, out_version);
    if (status.ok()) sets.push_back(path);
    return status;
  }

  Status DeleteNode(const std::string& path, int32_t version,
                    ZkRequestPriority priority) override {
    if (fail_delete_once == path) {
      fail_delete_once.clear();
      return Status::IOError("injected delete failure");
    }
    auto status =
        Apply(&nodes, {ZkMultiOp::kDelete, path, version, {}}, nullptr);
    if (status.ok()) deleted.push_back(path);
    return status;
  }

  Status GetChildren(const std::string& path,
                     std::vector<std::string>* children,
                     ZkRequestPriority priority) override {
    reads.push_back(path);
    if (before_children) before_children(path);
    if (!nodes.contains(path)) return ZkStatusFromRc(ZNONODE);
    const auto prefix = path + "/";
    children->clear();
    for (auto it = nodes.lower_bound(prefix);
         it != nodes.end() && it->first.starts_with(prefix); ++it) {
      if (it->first.find('/', prefix.size()) == std::string::npos) {
        children->push_back(it->first.substr(prefix.size()));
      }
    }
    return Status::OK();
  }

  Status Multi(const std::vector<ZkMultiOp>& ops, ZkRequestPriority priority,
               std::vector<int32_t>* out_versions) override {
    ++multi_calls;
    auto hook = std::move(before_multi);
    before_multi = nullptr;
    if (hook) hook(ops, priority);
    auto trial = nodes;
    std::vector<int32_t> versions(ops.size(), -1);
    for (size_t i = 0; i < ops.size(); ++i) {
      if (ops[i].type == ZkMultiOp::kDelete &&
          fail_delete_once == ops[i].path) {
        fail_delete_once.clear();
        return Status::IOError("injected delete failure");
      }
      auto status = Apply(&trial, ops[i], &versions[i]);
      if (!status.ok()) return status;
    }
    nodes = std::move(trial);
    size_t deletes = 0;
    for (const auto& op : ops) {
      if (op.type != ZkMultiOp::kDelete) continue;
      deleted.push_back(op.path);
      ++deletes;
    }
    if (deletes > 0) multi_delete_counts.push_back(deletes);
    if (out_versions != nullptr) *out_versions = std::move(versions);
    return Status::OK();
  }

  static Status Apply(Nodes* nodes, const ZkMultiOp& op, int32_t* version) {
    const auto it = nodes->find(op.path);
    if (op.type == ZkMultiOp::kCreate) {
      const auto parent = op.path.substr(0, op.path.rfind('/'));
      if (!parent.empty() && !nodes->contains(parent))
        return ZkStatusFromRc(ZNONODE);
      if (it != nodes->end()) return ZkStatusFromRc(ZNODEEXISTS);
      nodes->emplace(op.path, Node{op.data});
      if (version != nullptr) *version = 0;
      return Status::OK();
    }
    if (it == nodes->end()) return ZkStatusFromRc(ZNONODE);
    if (op.version != -1 && op.version != it->second.version) {
      return ZkStatusFromRc(ZBADVERSION);
    }
    if (op.type == ZkMultiOp::kSet) {
      it->second.data = op.data;
      ++it->second.version;
      if (version != nullptr) *version = it->second.version;
    }
    if (op.type == ZkMultiOp::kDelete) {
      const auto prefix = op.path + "/";
      const auto child = nodes->lower_bound(prefix);
      if (child != nodes->end() && child->first.starts_with(prefix)) {
        return ZkStatusFromRc(ZNOTEMPTY);
      }
      nodes->erase(it);
    }
    return Status::OK();
  }

  Nodes nodes;
  size_t multi_calls = 0;
  std::function<void(const std::string&)> before_children;
  std::vector<std::string> reads;
  std::vector<std::string> syncs;
  std::string stale_read_once;
  bool stale_read_not_found = false;
  std::vector<std::string> sets;
  std::vector<std::string> deleted;
  std::vector<size_t> multi_delete_counts;
  std::string fail_set_once;
  std::string fail_delete_once;
  std::function<void(const std::vector<ZkMultiOp>&, ZkRequestPriority)>
      before_multi;
};

TEST(VersionBlockGcCodecTest, RoundTripsMoreThanOneMiBOfEncodedChunks) {
  std::vector<uint64_t> sorted(240000);
  for (size_t i = 0; i < sorted.size(); ++i)
    sorted[i] = i * (uint64_t{1} << 28);
  sorted.push_back(sorted.back() + 1);
  sorted.push_back(UINT64_MAX - 1);
  sorted.push_back(UINT64_MAX);
  std::vector<uint64_t> unsorted(sorted.rbegin(), sorted.rend());

  std::vector<std::string> chunks;
  ASSERT_TRUE(EncodeRetiredOffsetsToChunks(unsorted, &chunks).ok());
  size_t total_bytes = 0;
  for (const auto& chunk : chunks) {
    EXPECT_LE(chunk.size(), kGcStagingChunkMaxPayloadBytes);
    total_bytes += chunk.size();
  }
  EXPECT_GT(total_bytes, kGcMaxZkPacketBytes);
  EXPECT_GT(chunks.size(), 1u);

  std::vector<uint64_t> decoded;
  ASSERT_TRUE(DecodeRetiredOffsetsFromChunks(chunks, chunks.size(),
                                             sorted.size(), 0, &decoded)
                  .ok());
  EXPECT_EQ(decoded, sorted);
  std::swap(chunks[0], chunks[1]);
  EXPECT_TRUE(DecodeRetiredOffsetsFromChunks(chunks, chunks.size(),
                                             sorted.size(), 0, &decoded)
                  .IsCorruption());
}

TEST(VersionBlockGcCodecTest,
     RejectsMalformedRunsAndCountsWithoutPartialOutput) {
  std::vector<std::string> chunks;
  EXPECT_TRUE(
      EncodeRetiredOffsetsToChunks({3, 2, 3}, &chunks).IsInvalidArgument());
  ASSERT_TRUE(EncodeRetiredOffsetsToChunks({1, 3}, &chunks).ok());
  const auto good = chunks.front();
  std::vector<uint64_t> decoded{100};
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 2, 2, 0, &decoded).IsCorruption());
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 3, 0, &decoded).IsCorruption());
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 2, 3, &decoded).IsCorruption());

  chunks[0].back() = static_cast<char>(0x80);
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 2, 0, &decoded).IsCorruption());
  chunks[0] = good;
  chunks[0][good.size() - 2] = 0;
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 2, 0, &decoded).IsCorruption());
  chunks[0] = good;
  chunks[0].replace(good.size() - 1, 1, "\x81\0", 2);
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 2, 0, &decoded).IsCorruption());

  ASSERT_TRUE(EncodeRetiredOffsetsToChunks({UINT64_MAX}, &chunks).ok());
  chunks[0][chunks[0].size() - 2] = 3;
  EXPECT_TRUE(
      DecodeRetiredOffsetsFromChunks(chunks, 1, 1, 0, &decoded).IsCorruption());
  EXPECT_EQ(decoded, (std::vector<uint64_t>{100}));
}

class VersionBlockGcTest : public testing::Test {
 protected:
  void SetUp() override {
    ASSERT_TRUE(gc.InitializeLayout().ok());
    ASSERT_EQ(gc.RootPath(), "/elsm_version_gc/db_8/pool_3/slot_1");
  }

  void Seal(uint64_t expected, uint64_t attempt_id,
            std::vector<uint64_t> blocks) {
    StagingHandle handle;
    ASSERT_TRUE(gc.StageRetiredBlocks(attempt_id, Stage(attempt_id), blocks,
                                      10000, &handle)
                    .ok());
    uint64_t seq;
    ASSERT_TRUE(gc.SealPending(handle, &seq).ok());
    EXPECT_EQ(seq, expected);
    ASSERT_TRUE(gc.SealPending(handle, &seq).ok());
    EXPECT_EQ(seq, expected);
  }

  void SealWithoutReads(uint64_t id) {
    StagingHandle handle;
    ASSERT_TRUE(
        gc.StageRetiredBlocks(id, Stage(id), {id}, 10000, &handle).ok());
    zk.reads.clear();
    const auto before = zk.multi_calls;
    uint64_t seq;
    ASSERT_TRUE(gc.SealPending(handle, &seq).ok());
    EXPECT_EQ(id, seq);
    EXPECT_TRUE(zk.reads.empty());
    EXPECT_EQ(before + 1, zk.multi_calls);
  }

  static std::string Stage(uint64_t id) {
    return VersionBlockGcSlot::StagingName(7, id);
  }

  std::string StagingPath(uint64_t id) const {
    return gc.RootPath() + "/staging/" + Stage(id);
  }

  std::string VtPath(uint64_t seq) const {
    return gc.RootPath() + "/vts/" + VersionBlockGcSlot::VtName(seq);
  }

  std::string StatePath() const { return gc.RootPath() + "/gc_state"; }

  GcSlotState State() const {
    const auto& data = zk.nodes.at(StatePath()).data;
    return {DecodeFixed64(data.data()), DecodeFixed64(data.data() + 8),
            DecodeFixed64(data.data() + 16), DecodeFixed64(data.data() + 24),
            DecodeFixed64(data.data() + 32)};
  }

  VtDecisionState Decision(uint64_t seq) const {
    return static_cast<VtDecisionState>(zk.nodes.at(VtPath(seq)).data.at(28));
  }

  Status Reclaim(const std::set<std::string>& holders,
                 uint32_t max_window = 32) {
    return gc.ReclaimOnce(
        holders, 10000,
        [&](uint64_t seq, const std::vector<uint64_t>& blocks, uint32_t index,
            bool final) {
          EXPECT_EQ(index, 0u);
          EXPECT_TRUE(final);
          released_seqs.push_back(seq);
          released_blocks.insert(released_blocks.end(), blocks.begin(),
                                 blocks.end());
          return Status::OK();
        },
        max_window, &stats);
  }

  FakeVersionBlockGcZk zk;
  VersionBlockGcSlot gc{&zk, 8, 3, 1};
  const std::string a = VersionBlockGcSlot::ComputeHolderName(7, 20);
  const std::string b = VersionBlockGcSlot::ComputeHolderName(3, 21);
  GcReclaimStats stats;
  std::vector<uint64_t> released_seqs;
  std::vector<uint64_t> released_blocks;
};

TEST_F(VersionBlockGcTest, SealsAndCommitsBatchWithOneMultiPerCallAndNoReads) {
  SealWithoutReads(1);
  SealWithoutReads(2);
  const auto before = zk.multi_calls;
  ASSERT_TRUE(gc.CommitPendingBatch({2, 1, 2}).ok());
  EXPECT_TRUE(zk.reads.empty());
  EXPECT_EQ(before + 1, zk.multi_calls);
  EXPECT_EQ(VtDecisionState::kCommitted, Decision(1));
  EXPECT_EQ(VtDecisionState::kCommitted, Decision(2));

  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  EXPECT_TRUE(
      std::ranges::is_permutation(zk.reads, std::vector{VtPath(1), VtPath(2)}));
  EXPECT_EQ(before + 1, zk.multi_calls);
}

TEST_F(VersionBlockGcTest,
       SealRereadsStagingAndStateAfterEitherVersionChanges) {
  VersionBlockGcSlot other(&zk, 8, 3, 1);
  ASSERT_TRUE(other.AdmitOrRegisterHolder(a, 0).ok());
  for (uint64_t id : {1, 2}) {
    StagingHandle handle;
    ASSERT_TRUE(
        gc.StageRetiredBlocks(id, Stage(id), {id}, 10000, &handle).ok());
    if (id == 2) ++zk.nodes.at(StagingPath(id)).version;
    zk.reads.clear();
    const auto before = zk.multi_calls;
    uint64_t seq;
    ASSERT_TRUE(gc.SealPending(handle, &seq).ok());
    EXPECT_EQ(id, seq);
    EXPECT_EQ(before + 2, zk.multi_calls);
    EXPECT_TRUE(std::ranges::is_permutation(
        zk.reads, std::vector{StagingPath(id), StatePath()}));
    EXPECT_EQ(1u, State().admission_ver);
  }
}

TEST_F(VersionBlockGcTest, SealValidatesUnversionedAndConflictingStaging) {
  StagingHandle handle;
  ASSERT_TRUE(gc.StageRetiredBlocks(1, Stage(1), {10}, 10000, &handle).ok());
  StagingHandle remote{8, 3, 1, Stage(1), 1, 1, 1};
  uint64_t seq;
  zk.reads.clear();
  ASSERT_TRUE(gc.SealPending(remote, &seq).ok());
  EXPECT_EQ((std::vector<std::string>{StagingPath(1)}), zk.reads);
  EXPECT_EQ(1u, seq);

  ASSERT_TRUE(gc.StageRetiredBlocks(2, Stage(2), {20}, 10000, &handle).ok());
  auto& dir = zk.nodes.at(StagingPath(2));
  ++dir.version;
  dir.data.clear();
  EXPECT_TRUE(gc.SealPending(handle, &seq).IsCorruption());
  EXPECT_EQ(1u, State().alloc_hi_seq);
  EXPECT_FALSE(zk.nodes.contains(VtPath(2)));
}

TEST_F(VersionBlockGcTest, SealSyncsAfterStaleFollowerRead) {
  StagingHandle handle;
  ASSERT_TRUE(gc.StageRetiredBlocks(1, Stage(1), {10}, 10000, &handle).ok());
  StagingHandle remote1{8, 3, 1, Stage(1), 1, 1, 1};
  zk.stale_read_once = StagingPath(1);
  zk.stale_read_not_found = true;
  zk.syncs.clear();
  uint64_t seq = 0;
  ASSERT_TRUE(gc.SealPending(remote1, &seq).ok());
  EXPECT_EQ(1u, seq);
  EXPECT_EQ((std::vector<std::string>{StagingPath(1)}), zk.syncs);

  ASSERT_TRUE(gc.StageRetiredBlocks(2, Stage(2), {20}, 10000, &handle).ok());
  StagingHandle remote2{8, 3, 1, Stage(2), 2, 1, 1};
  zk.stale_read_once = StagingPath(2);
  zk.stale_read_not_found = false;
  zk.syncs.clear();
  ASSERT_TRUE(gc.SealPending(remote2, &seq).ok());
  EXPECT_EQ(2u, seq);
  EXPECT_EQ((std::vector<std::string>{StagingPath(2)}), zk.syncs);
}

TEST_F(VersionBlockGcTest, CommitReloadsWholeBatchAfterExternalDecision) {
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  VersionBlockGcSlot other(&zk, 8, 3, 1);
  ASSERT_TRUE(other.CommitPendingBatch({2}).ok());
  zk.reads.clear();
  const auto before = zk.multi_calls;
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  EXPECT_EQ(before + 2, zk.multi_calls);
  EXPECT_TRUE(
      std::ranges::is_permutation(zk.reads, std::vector{VtPath(1), VtPath(2)}));
  EXPECT_EQ(VtDecisionState::kCommitted, Decision(1));
  EXPECT_EQ(1, zk.nodes.at(VtPath(2)).version);

  Seal(3, 3, {30});
  Seal(4, 4, {40});
  ASSERT_TRUE(other.AbortPending(4, Stage(4)).ok());
  EXPECT_TRUE(gc.CommitPendingBatch({3, 4}).IsAborted());
  EXPECT_EQ(VtDecisionState::kPending, Decision(3));
  EXPECT_EQ(VtDecisionState::kAborted, Decision(4));
  zk.reads.clear();
  ASSERT_TRUE(gc.CommitPendingBatch({3}).ok());
  EXPECT_EQ((std::vector<std::string>{VtPath(3)}), zk.reads);
}

TEST_F(VersionBlockGcTest, AdmissionAbortAndReclaimKeepSealCacheCoherent) {
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 2).ok());
  SealWithoutReads(1);
  ASSERT_TRUE(gc.AbortPending(1, Stage(1)).ok());
  ASSERT_TRUE(gc.AcquireOpHold("hold", 2).ok());
  SealWithoutReads(2);
  const auto before = zk.multi_calls;
  EXPECT_TRUE(gc.CommitPendingBatch({1, 2}).IsAborted());
  EXPECT_EQ(before, zk.multi_calls);
  zk.reads.clear();
  ASSERT_TRUE(gc.CommitPendingBatch({2}).ok());
  EXPECT_EQ((std::vector<std::string>{VtPath(2)}), zk.reads);
  ASSERT_TRUE(Reclaim({a}, 1).ok());
  SealWithoutReads(3);
  ASSERT_TRUE(Reclaim({a}).ok());
  SealWithoutReads(4);
  EXPECT_EQ(2u, State().admission_ver);
  EXPECT_EQ(2u, State().scan_cursor_vt_seq);
  EXPECT_EQ(2u, State().admission_floor_vt_seq);
  EXPECT_EQ(2u, State().applied_vt_seq);
  EXPECT_EQ((std::vector<uint64_t>{2}), released_blocks);
}

TEST_F(VersionBlockGcTest, FailedReclaimCheckpointInvalidatesCachedState) {
  SealWithoutReads(1);
  ASSERT_TRUE(gc.CommitPendingBatch({1}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());
  zk.fail_set_once = StatePath();
  ASSERT_TRUE(Reclaim({a}).IsIOError());
  StagingHandle handle;
  ASSERT_TRUE(gc.StageRetiredBlocks(2, Stage(2), {2}, 10000, &handle).ok());
  zk.reads.clear();
  uint64_t seq;
  ASSERT_TRUE(gc.SealPending(handle, &seq).ok());
  EXPECT_EQ((std::vector<std::string>{StatePath()}), zk.reads);
  EXPECT_EQ(2u, seq);
  EXPECT_EQ(0u, State().applied_vt_seq);
}

TEST_F(VersionBlockGcTest, ConcurrentSealDuringFloorReadDoesNotStarveReclaim) {
  Seal(1, 1, {10});
  ASSERT_TRUE(gc.CommitPendingBatch({1}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());
  uint64_t next = 2;
  zk.before_children = [&](const std::string& path) {
    if (path != gc.RootPath() + "/holders") return;
    std::thread sealer([&] { Seal(next, next, {next * 10}); });
    sealer.join();
    ++next;
  };

  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ(stats.cas_retries, 0u);
  EXPECT_EQ(State().alloc_hi_seq, 2u);
  EXPECT_EQ(State().scan_cursor_vt_seq, 1u);
  EXPECT_EQ(State().applied_vt_seq, 1u);
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));
}

TEST_F(VersionBlockGcTest, ReclaimsBoundedPrefixThroughMinimumInheritedFloor) {
  for (uint64_t seq = 1; seq <= 4; ++seq) Seal(seq, seq, {seq * 10});
  ASSERT_TRUE(gc.CommitPendingBatch({2, 3, 4}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(b, 1).ok());
  ASSERT_TRUE(Reclaim({a, b}).ok());
  EXPECT_TRUE(released_seqs.empty());
  EXPECT_EQ(State().scan_cursor_vt_seq, 0u);
  EXPECT_FALSE(stats.has_more);

  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  ASSERT_TRUE(gc.UpdateHolderFloorMonotonic(b, 4).ok());
  ASSERT_TRUE(Reclaim({a, b}).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));
  EXPECT_EQ(State().admission_floor_vt_seq, 1u);

  ASSERT_TRUE(gc.UpdateHolderFloorMonotonic(a, 3).ok());
  EXPECT_TRUE(gc.UpdateHolderFloorMonotonic(a, 2).IsAborted());
  ASSERT_TRUE(Reclaim({a, b}, 1).ok());
  EXPECT_EQ(State().scan_cursor_vt_seq, 2u);
  ASSERT_TRUE(Reclaim({a, b}).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1, 2, 3}));
  EXPECT_EQ(released_blocks, (std::vector<uint64_t>{10, 20, 30}));
  EXPECT_EQ(State().applied_vt_seq, 3u);
}

TEST_F(VersionBlockGcTest, FailedComputeHolderRemovalUnblocksPrimaryReclaim) {
  const auto dead = VersionBlockGcSlot::ComputeHolderName(5, 23);
  const auto holder_path = gc.RootPath() + "/holders/" + dead;
  for (uint64_t seq = 1; seq <= 4; ++seq) Seal(seq, seq, {seq * 10});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2, 3, 4}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 4).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(b, 3).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(dead, 1).ok());

  std::set<std::string> expected_holders{a, b, dead};
  ASSERT_TRUE(Reclaim(expected_holders).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));
  EXPECT_EQ(State().applied_vt_seq, 1u);

  zk.fail_delete_once = holder_path;
  EXPECT_TRUE(gc.UnregisterHolder(dead).IsIOError());
  EXPECT_TRUE(zk.nodes.contains(holder_path));
  ASSERT_TRUE(Reclaim(expected_holders).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));

  ASSERT_TRUE(gc.UnregisterHolder(dead).ok());
  EXPECT_FALSE(zk.nodes.contains(holder_path));
  ASSERT_TRUE(Reclaim(expected_holders).ok());
  EXPECT_TRUE(stats.paused_missing_holder);
  EXPECT_EQ(State().applied_vt_seq, 1u);

  expected_holders.erase(dead);
  ASSERT_TRUE(Reclaim(expected_holders).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1, 2, 3}));
  EXPECT_EQ(released_blocks, (std::vector<uint64_t>{10, 20, 30}));
  EXPECT_EQ(State().applied_vt_seq, 3u);
  EXPECT_FALSE(stats.paused_missing_holder);
  EXPECT_TRUE(zk.nodes.contains(VtPath(4)));

  ASSERT_TRUE(gc.UnregisterHolder(dead).ok());
  ASSERT_TRUE(Reclaim(expected_holders).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1, 2, 3}));
}

TEST_F(VersionBlockGcTest,
       BatchesAppliedCheckpointsAndBoundsCleanupTransactions) {
  std::vector<uint64_t> seqs(82);
  std::iota(seqs.begin(), seqs.end(), 1);
  for (auto seq : seqs) Seal(seq, seq, {seq * 10});
  ASSERT_TRUE(gc.CommitPendingBatch(seqs).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 81).ok());
  zk.reads.clear();
  zk.sets.clear();

  ASSERT_TRUE(Reclaim({a}, 16).ok());
  EXPECT_TRUE(stats.has_more);
  EXPECT_EQ(16u, stats.reclaimed_vts);
  EXPECT_EQ(16u, stats.reclaimed_blocks);
  EXPECT_EQ(16u, State().applied_vt_seq);
  EXPECT_EQ((std::vector<std::string>{StatePath()}), zk.sets);
  EXPECT_EQ((std::vector<size_t>{48}), zk.multi_delete_counts);
  for (uint64_t seq = 1; seq <= 16; ++seq) {
    EXPECT_EQ(1, std::count(zk.reads.begin(), zk.reads.end(), VtPath(seq)));
  }

  zk.sets.clear();
  zk.multi_delete_counts.clear();
  ASSERT_TRUE(Reclaim({a}, 65).ok());
  EXPECT_FALSE(stats.has_more);
  EXPECT_EQ(65u, stats.reclaimed_vts);
  EXPECT_EQ(81u, State().applied_vt_seq);
  EXPECT_EQ((std::vector<std::string>{StatePath(), StatePath()}), zk.sets);
  EXPECT_EQ((std::vector<size_t>{64, 64, 64, 3}), zk.multi_delete_counts);
  EXPECT_EQ((std::vector<uint64_t>{seqs.begin(), seqs.end() - 1}),
            released_seqs);
  for (uint64_t seq = 1; seq <= 81; ++seq) {
    EXPECT_FALSE(zk.nodes.contains(StagingPath(seq) + "/chunk_0"));
    EXPECT_FALSE(zk.nodes.contains(StagingPath(seq)));
    EXPECT_FALSE(zk.nodes.contains(VtPath(seq)));
  }
  EXPECT_TRUE(zk.nodes.contains(VtPath(82)));

  ASSERT_TRUE(gc.UpdateHolderFloorMonotonic(a, 82).ok());
  ASSERT_TRUE(Reclaim({a}, 1).ok());
  EXPECT_FALSE(stats.has_more);
  EXPECT_EQ(seqs, released_seqs);
  zk.reads.clear();
  ASSERT_TRUE(Reclaim({a}, 1).ok());
  EXPECT_FALSE(stats.has_more);
  EXPECT_EQ(0u, stats.reclaimed_vts);
  EXPECT_EQ(
      0, std::count(zk.reads.begin(), zk.reads.end(), gc.RootPath() + "/vts"));
}

TEST_F(VersionBlockGcTest,
       CheckpointsReleasedPrefixBeforeReturningReleaseError) {
  for (uint64_t seq = 1; seq <= 5; ++seq) Seal(seq, seq, {seq * 10});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2, 3, 4, 5}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 5).ok());
  zk.sets.clear();
  const auto status = gc.ReclaimOnce(
      {a}, 10000,
      [&](uint64_t seq, const std::vector<uint64_t>& blocks, uint32_t, bool) {
        if (seq == 3) return Status::IOError("injected release failure");
        released_seqs.push_back(seq);
        released_blocks.insert(released_blocks.end(), blocks.begin(),
                               blocks.end());
        return Status::OK();
      },
      5, &stats);
  EXPECT_TRUE(status.IsIOError());
  EXPECT_EQ(2u, State().applied_vt_seq);
  EXPECT_EQ(5u, State().admission_floor_vt_seq);
  EXPECT_EQ(2u, stats.reclaimed_vts);
  EXPECT_EQ(2u, stats.reclaimed_blocks);
  EXPECT_EQ((std::vector<std::string>{StatePath()}), zk.sets);
  EXPECT_EQ((std::vector<size_t>{6}), zk.multi_delete_counts);
  EXPECT_FALSE(zk.nodes.contains(VtPath(2)));
  EXPECT_TRUE(zk.nodes.contains(VtPath(3)));

  ASSERT_TRUE(Reclaim({a}, 5).ok());
  EXPECT_FALSE(stats.has_more);
  EXPECT_EQ(5u, State().applied_vt_seq);
  EXPECT_EQ(3u, stats.reclaimed_vts);
  EXPECT_EQ((std::vector<uint64_t>{1, 2, 3, 4, 5}), released_seqs);
  EXPECT_EQ((std::vector<uint64_t>{10, 20, 30, 40, 50}), released_blocks);
}

TEST_F(VersionBlockGcTest, CleansPartialDeletesAndRetriesSteadyStateCleanup) {
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 0).ok());
  ASSERT_TRUE(Reclaim({a}).ok());
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  ASSERT_TRUE(gc.UpdateHolderFloorMonotonic(a, 2).ok());
  zk.before_multi = [&](const auto&, auto) {
    zk.before_multi = [&](const auto&, auto priority) {
      EXPECT_EQ(ZkRequestPriority::kBackground, priority);
      ASSERT_TRUE(
          zk.DeleteNode(StagingPath(1) + "/chunk_0", -1, priority).ok());
      zk.fail_delete_once = StagingPath(2);
    };
  };

  EXPECT_TRUE(Reclaim({a}).IsIOError());
  EXPECT_EQ(2u, State().applied_vt_seq);
  EXPECT_EQ(
      (std::vector<std::string>{StagingPath(1) + "/chunk_0", StagingPath(1),
                                VtPath(1), StagingPath(2) + "/chunk_0"}),
      zk.deleted);
  EXPECT_TRUE(zk.multi_delete_counts.empty());
  EXPECT_TRUE(zk.nodes.contains(VtPath(2)));
  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ((std::vector<uint64_t>{1, 2}), released_seqs);
  EXPECT_FALSE(zk.nodes.contains(StagingPath(2)));
  EXPECT_FALSE(zk.nodes.contains(VtPath(2)));
}

TEST_F(VersionBlockGcTest, PausesForEmptyOrIncompleteExpectedMembership) {
  Seal(1, 1, {10});
  ASSERT_TRUE(gc.CommitPendingBatch({1}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());
  ASSERT_TRUE(Reclaim({}).ok());
  EXPECT_TRUE(stats.paused_missing_holder);
  ASSERT_TRUE(Reclaim({a, b}).ok());
  EXPECT_TRUE(stats.paused_missing_holder);
  EXPECT_EQ(State().admission_floor_vt_seq, 0u);
  EXPECT_EQ(State().scan_cursor_vt_seq, 0u);
  EXPECT_TRUE(released_blocks.empty());
}

TEST_F(VersionBlockGcTest, PendingFloorAndExplicitOldVersionHold) {
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  Seal(3, 3, {30});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2, 3}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());
  const auto copy = VersionBlockGcSlot::CopyHoldName(1, 3, "edit", 17, 2);
  const auto snap = VersionBlockGcSlot::SnapshotHoldName(7, 2);
  const auto admission = State().admission_ver;
  ASSERT_TRUE(gc.AcquireOpHoldsBatch({{copy, 1}, {snap, 3}}).ok());
  EXPECT_EQ(State().admission_ver, admission + 1);

  HolderFloorTracker tracker;
  tracker.OnFloorPublished(1);
  uint64_t floor;
  ASSERT_TRUE(tracker.TryReservePendingFloor(3, &floor));
  EXPECT_EQ(floor, 3u);
  EXPECT_EQ(tracker.PublishedFloor(), 1u);
  EXPECT_EQ(tracker.EffectiveFloor(), 3u);
  EXPECT_FALSE(tracker.TryReservePendingFloor(2, &floor));
  EXPECT_FALSE(tracker.CanAdmitLocalVersion(1, false));
  EXPECT_TRUE(tracker.CanAdmitLocalVersion(1, true));
  EXPECT_TRUE(tracker.CanAdmitLocalVersion(3, false));
  tracker.OnFloorPublishFailed(3);
  EXPECT_FALSE(tracker.CanAdmitLocalVersion(1, false));

  ASSERT_TRUE(gc.UpdateHolderFloorMonotonic(a, 3).ok());
  tracker.OnFloorPublished(3);
  tracker.OnFloorPublished(1);
  EXPECT_EQ(tracker.PublishedFloor(), 3u);
  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));
  ASSERT_TRUE(gc.ReleaseOpHoldsBatch({copy, snap}).ok());
  ASSERT_TRUE(gc.ReleaseOpHold(copy).ok());
  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1, 2, 3}));
}

TEST_F(VersionBlockGcTest, TrailingAbortedVtLeavesCurrentVersionAdmissible) {
  std::vector<uint64_t> committed;
  for (uint64_t seq = 1; seq <= 10; ++seq) {
    Seal(seq, seq, {seq * 10});
    committed.push_back(seq);
  }
  Seal(11, 11, {110});
  ASSERT_TRUE(gc.CommitPendingBatch(committed).ok());
  ASSERT_TRUE(gc.AbortPending(11, Stage(11)).ok());
  EXPECT_TRUE(gc.CommitPendingBatch({11}).IsAborted());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 10).ok());

  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ(stats.skipped_aborted, 1u);
  EXPECT_EQ(State().scan_cursor_vt_seq, 11u);
  EXPECT_EQ(State().admission_floor_vt_seq, 10u);
  EXPECT_EQ(State().applied_vt_seq, 10u);
  EXPECT_EQ(released_seqs, committed);
  EXPECT_FALSE(zk.nodes.contains(VtPath(11)));
  EXPECT_FALSE(zk.nodes.contains(StagingPath(11)));
  EXPECT_TRUE(gc.AdmitOrRegisterHolder(b, 10).ok());
  EXPECT_TRUE(gc.AcquireOpHold("subwork_1_1", 9).IsAborted());
}

TEST(HolderFloorTrackerTest, ResetsOnPoolPromotionAndRetriesPendingFloor) {
  HolderFloorTracker tracker;
  tracker.ResetForPool(10, 1);
  tracker.OnFloorPublished(8);
  uint64_t target = 0;
  ASSERT_TRUE(tracker.TryReservePendingFloor(12, &target));
  EXPECT_EQ(12u, target);
  EXPECT_FALSE(tracker.CanAdmitLocalVersion(11, false));
  EXPECT_TRUE(tracker.CanAdmitLocalVersion(11, true));
  EXPECT_FALSE(tracker.TryReservePendingFloor(12, &target));
  tracker.OnFloorPublishFailed(12);
  EXPECT_EQ(8u, tracker.PublishedFloor());
  EXPECT_EQ(12u, tracker.EffectiveFloor());
  ASSERT_TRUE(tracker.TryReservePendingFloor(12, &target));
  tracker.ResetForPool(10, 1);
  EXPECT_EQ(12u, tracker.EffectiveFloor());
  tracker.OnFloorPublished(target);
  ASSERT_TRUE(tracker.TryReservePendingFloor(13, &target));

  tracker.ResetForPool(11, 1);
  EXPECT_FALSE(tracker.TracksPool(10, 1));
  EXPECT_TRUE(tracker.TracksPool(11, 1));
  EXPECT_EQ(0u, tracker.PublishedFloor());
  EXPECT_EQ(0u, tracker.EffectiveFloor());
  tracker.OnFloorPublished(2);
  ASSERT_TRUE(tracker.TryReservePendingFloor(3, &target));
  EXPECT_EQ(3u, target);
  EXPECT_FALSE(tracker.CanAdmitLocalVersion(2, false));
  tracker.OnFloorPublished(target);
  tracker.ResetForPool(11, 2);
  EXPECT_EQ(0u, tracker.EffectiveFloor());
}

TEST_F(VersionBlockGcTest, ExportedPinHoldProtectsVersionAcrossSlotTakeover) {
  const auto old_owner = VersionBlockGcSlot::SlotOwnerHolderName(4, 1);
  const auto new_owner = VersionBlockGcSlot::SlotOwnerHolderName(5, 2);
  const auto hold = VersionBlockGcSlot::PinHoldName(1, 1, 17);
  ASSERT_EQ("pin_1_1_17", hold);
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  ASSERT_TRUE(gc.CommitPendingBatch({1}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(old_owner, 1).ok());
  ASSERT_TRUE(gc.AcquireOpHold(hold, 1, true).ok());
  EXPECT_TRUE(gc.AcquireOpHold(hold, 1, true).IsAborted());

  ASSERT_TRUE(gc.ReconcilePendingVtsOnTakeover({2}, "", new_owner, 2).ok());
  EXPECT_FALSE(zk.nodes.contains(gc.RootPath() + "/holders/" + old_owner));
  EXPECT_TRUE(zk.nodes.contains(gc.RootPath() + "/op_holds/" + hold));
  ASSERT_TRUE(Reclaim({new_owner}).ok());
  EXPECT_EQ((std::vector<uint64_t>{10}), released_blocks);
  EXPECT_EQ(1u, State().admission_floor_vt_seq);
  ASSERT_TRUE(gc.ReleaseOpHold(hold).ok());
  ASSERT_TRUE(Reclaim({new_owner}).ok());
  EXPECT_EQ((std::vector<uint64_t>{10, 20}), released_blocks);
  EXPECT_EQ(2u, State().admission_floor_vt_seq);
}

TEST_F(VersionBlockGcTest,
       StandbyCleansPriorSubworkAndUnsealedCompactionStaging) {
  const std::vector<std::string> keep{"subwork_8_1", "subwork_7_0",
                                      "subwork_07_1", "subwork_7_01",
                                      "subwork_7_1_extra"};
  for (const auto& name : keep) ASSERT_TRUE(gc.AcquireOpHold(name, 0).ok());
  ASSERT_TRUE(gc.AcquireOpHold("subwork_7_2", 0).ok());
  std::set<std::pair<uint64_t, uint64_t>> holds{{6, 1}};
  ASSERT_TRUE(gc.ListSubworkOpHolds(8, &holds).ok());
  EXPECT_EQ(holds, (decltype(holds){{6, 1}, {7, 2}}));

  Seal(1, 1, {10});
  StagingHandle handle;
  for (const auto& name :
       {Stage(2), Stage(0), VersionBlockGcSlot::StagingName(8, 1)})
    ASSERT_TRUE(gc.StageRetiredBlocks(2, name, {11}, 10000, &handle).ok());
  ASSERT_TRUE(gc.ReleaseTakeoverHolds(3, 12, {}, {}, 8).ok());
  const auto path = gc.RootPath() + "/op_holds/";
  EXPECT_FALSE(zk.nodes.contains(path + "subwork_7_2"));
  for (const auto& name : keep) EXPECT_TRUE(zk.nodes.contains(path + name));
  EXPECT_FALSE(zk.nodes.contains(StagingPath(2)));
  EXPECT_TRUE(zk.nodes.contains(StagingPath(1)));
  EXPECT_TRUE(zk.nodes.contains(StagingPath(0)));
  EXPECT_TRUE(zk.nodes.contains(gc.RootPath() + "/staging/attempt_8_1"));
}

TEST_F(VersionBlockGcTest, TakeoverKeepsHoldersUntilExactAttemptSettlement) {
  const auto dead = VersionBlockGcSlot::ComputeHolderName(7, 12);
  const auto survivor = VersionBlockGcSlot::ComputeHolderName(7, 13);
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(dead, 0).ok());
  Seal(1, 101, {10, 12});
  Seal(2, 102, {11});
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(survivor, 2).ok());
  const std::vector<std::string> obsolete{"copy_2_3_sync_1_1",
                                          "copy_2_3_staged-addl0_5_12",
                                          "snap_12_1", "subwork_14_1"};
  const std::vector<std::string> live{
      "copy_2_31_sync_1_1", "copy_3_3_sync_1_1", "copy_2_3_staged-addl0_5_13",
      "snap_123_1",         "snap_12_bad",       "copy_2_3_sync_1_1_extra",
      "subwork_14_2",       "pin_2_3_4"};
  for (const auto& name : obsolete) ASSERT_TRUE(gc.AcquireOpHold(name, 0).ok());
  for (const auto& name : live) ASSERT_TRUE(gc.AcquireOpHold(name, 2).ok());
  ASSERT_TRUE(gc.ResolvePendingVts({101}).ok());
  ASSERT_EQ(Decision(1), VtDecisionState::kCommitted);
  ASSERT_EQ(Decision(2), VtDecisionState::kAborted);
  ASSERT_TRUE(gc.ReleaseTakeoverHolds(3, 12, {2}, {{14, 1}}, 14).ok());
  const auto path = gc.RootPath() + "/op_holds/";
  for (const auto& name : obsolete)
    EXPECT_FALSE(zk.nodes.contains(path + name));
  for (const auto& name : live) EXPECT_TRUE(zk.nodes.contains(path + name));
  ASSERT_TRUE(Reclaim({survivor}).ok());
  EXPECT_TRUE(released_blocks.empty());
  ASSERT_TRUE(gc.UnregisterHolder(dead).ok());
  ASSERT_TRUE(Reclaim({survivor}).ok());
  EXPECT_EQ(released_blocks, (std::vector<uint64_t>{10, 12}));
}

TEST_F(VersionBlockGcTest, TakeoverResolvesPendingAttemptsAndSwapsOwner) {
  const auto old_owner = VersionBlockGcSlot::SlotOwnerHolderName(7, 1);
  const auto new_owner = VersionBlockGcSlot::SlotOwnerHolderName(8, 2);
  const auto holders = gc.RootPath() + "/holders/";
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(old_owner, 0).ok());
  Seal(1, 101, {10});
  Seal(2, 102, {20});

  ASSERT_TRUE(
      gc.ReconcilePendingVtsOnTakeover({101}, old_owner, new_owner, 1).ok());
  EXPECT_EQ(Decision(1), VtDecisionState::kCommitted);
  EXPECT_EQ(Decision(2), VtDecisionState::kAborted);
  EXPECT_TRUE(zk.nodes.contains(StagingPath(101) + "/chunk_0"));
  EXPECT_FALSE(zk.nodes.contains(StagingPath(102)));
  EXPECT_FALSE(zk.nodes.contains(holders + old_owner));
  EXPECT_EQ(DecodeFixed64(zk.nodes.at(holders + new_owner).data.data()), 1u);
  EXPECT_EQ(State().admission_ver, 2u);
  ASSERT_TRUE(Reclaim({new_owner}).ok());
  EXPECT_EQ(released_blocks, (std::vector<uint64_t>{10}));
}

TEST_F(VersionBlockGcTest, TakeoverDiscoversStaleSlotOwners) {
  const auto first = VersionBlockGcSlot::SlotOwnerHolderName(2, 1);
  const auto second = VersionBlockGcSlot::SlotOwnerHolderName(3, 2);
  const auto current = VersionBlockGcSlot::SlotOwnerHolderName(4, 3);
  const auto holders = gc.RootPath() + "/holders/";
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 0).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(first, 0).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(second, 0).ok());
  const auto admission = State().admission_ver;
  ASSERT_TRUE(gc.ReconcilePendingVtsOnTakeover({}, "", current, 0).ok());
  EXPECT_FALSE(zk.nodes.contains(holders + first));
  EXPECT_FALSE(zk.nodes.contains(holders + second));
  EXPECT_TRUE(zk.nodes.contains(holders + current));
  EXPECT_TRUE(zk.nodes.contains(holders + a));
  EXPECT_EQ(admission + 1, State().admission_ver);
}

TEST_F(VersionBlockGcTest, HoldsCurrentFloorAfterAdmissionRace) {
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 2).ok());
  ASSERT_TRUE(Reclaim({a}, 1).ok());
  const auto admission = State().admission_ver;
  const auto first = VersionBlockGcSlot::CopyHoldName(2, 4, "sync", 10, 1);
  const auto second = VersionBlockGcSlot::CopyHoldName(3, 4, "sync", 10, 1);
  zk.before_multi = [&](const auto&, auto) {
    VersionBlockGcSlot other(&zk, 8, 3, 1);
    EXPECT_TRUE(
        other
            .ReclaimOnce(
                {a}, 10000, [](auto&&...) { return Status::OK(); }, 1, nullptr)
            .ok());
  };
  ASSERT_TRUE(gc.AcquireOpHoldsAtCurrentFloorBatch({first, second}).ok());
  const auto path = gc.RootPath() + "/op_holds/";
  EXPECT_EQ(2u, DecodeFixed64(zk.nodes.at(path + first).data.data()));
  EXPECT_EQ(2u, DecodeFixed64(zk.nodes.at(path + second).data.data()));
  EXPECT_EQ(admission + 1, State().admission_ver);
  ASSERT_TRUE(gc.ReleaseOpHoldsBatch({first, second}).ok());
}

TEST_F(VersionBlockGcTest,
       ReadsAdmissionVersionBeforeEnumeratingAndRetriesConflict) {
  for (uint64_t seq = 1; seq <= 5; ++seq) Seal(seq, seq, {seq * 10});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2, 3, 4, 5}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 5).ok());
  zk.reads.clear();
  const auto hold = VersionBlockGcSlot::SubworkHoldName(3, 1);
  zk.before_multi = [&](const std::vector<ZkMultiOp>& ops,
                        ZkRequestPriority priority) {
    ASSERT_EQ(ops.front().type, ZkMultiOp::kCheck);
    EXPECT_EQ(priority, ZkRequestPriority::kCommitCritical);
    ASSERT_GE(zk.reads.size(), 4u);
    EXPECT_EQ(zk.reads.front(), StatePath());
    EXPECT_EQ(zk.reads[1], gc.RootPath() + "/holders");
    EXPECT_EQ(zk.reads[2], gc.RootPath() + "/holders/" + a);
    EXPECT_EQ(zk.reads[3], gc.RootPath() + "/op_holds");
    VersionBlockGcSlot other(&zk, 8, 3, 1);
    EXPECT_TRUE(other.AcquireOpHold(hold, 2).ok());
  };

  ASSERT_TRUE(Reclaim({a}).ok());
  EXPECT_EQ(stats.cas_retries, 1u);
  EXPECT_EQ(State().admission_ver, 2u);
  EXPECT_EQ(State().admission_floor_vt_seq, 2u);
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1, 2}));
}

TEST_F(VersionBlockGcTest,
       RetriesReleaseAndCleansStagingAfterAppliedCheckpoint) {
  std::vector<uint64_t> blocks(kGcReleaseBatchBlocks + 2);
  std::iota(blocks.begin(), blocks.end(), 10);
  Seal(1, 1, blocks);
  ASSERT_TRUE(gc.CommitPendingBatch({1}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 1).ok());

  bool reject_final_batch = true;
  uint32_t next_batch = 0;
  std::vector<uint32_t> calls;
  std::vector<uint64_t> physically_released;
  auto release = [&](uint64_t seq, const std::vector<uint64_t>& batch,
                     uint32_t index, bool final) {
    EXPECT_EQ(seq, 1u);
    EXPECT_LE(batch.size(), kGcReleaseBatchBlocks);
    EXPECT_EQ(final, index == 1);
    calls.push_back(index);
    if (index < next_batch) return Status::OK();
    EXPECT_EQ(index, next_batch);
    if (final && reject_final_batch) return Status::IOError("lost final batch");
    physically_released.insert(physically_released.end(), batch.begin(),
                               batch.end());
    ++next_batch;
    return Status::OK();
  };

  EXPECT_TRUE(gc.ReclaimOnce({a}, 10000, release, 1).IsIOError());
  EXPECT_EQ(State().admission_floor_vt_seq, 1u);
  EXPECT_EQ(State().applied_vt_seq, 0u);
  EXPECT_EQ(physically_released.size(), kGcReleaseBatchBlocks);
  EXPECT_TRUE(zk.nodes.contains(StagingPath(1)));

  ASSERT_TRUE(gc.ResolvePendingVts({1}).ok());
  reject_final_batch = false;
  zk.fail_set_once = StatePath();
  EXPECT_TRUE(gc.ReclaimOnce({a}, 10000, release, 1).IsIOError());
  EXPECT_EQ(State().applied_vt_seq, 0u);
  EXPECT_EQ(physically_released, blocks);

  zk.fail_delete_once = StagingPath(1);
  EXPECT_TRUE(gc.ReclaimOnce({a}, 10000, release, 1).IsIOError());
  EXPECT_EQ(State().applied_vt_seq, 1u);
  EXPECT_EQ(physically_released, blocks);
  ASSERT_TRUE(gc.ReclaimOnce({a}, 10000, release, 1).ok());
  EXPECT_EQ(calls, (std::vector<uint32_t>{0, 1, 0, 1, 0, 1}));
  EXPECT_EQ(zk.deleted, (std::vector<std::string>{StagingPath(1) + "/chunk_0",
                                                  StagingPath(1), VtPath(1)}));
}

TEST_F(VersionBlockGcTest,
       ReplicaDrainCleansAppliedStagingWithoutAdmittingNextVt) {
  const auto holder = VersionBlockGcSlot::SlotOwnerHolderName(4, 2);
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(holder, 2).ok());
  ASSERT_TRUE(
      Reclaim({holder}).ok());  // This instance has checked its backlog.
  Seal(1, 1, {10});
  Seal(2, 2, {20});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());

  VersionBlockGcSlot other(&zk, 8, 3, 1);
  auto release = [&](uint64_t seq, const std::vector<uint64_t>&, uint32_t,
                     bool) {
    released_seqs.push_back(seq);
    return Status::OK();
  };
  zk.fail_delete_once = StagingPath(1);
  ASSERT_TRUE(other.ReclaimOnce({holder}, 10000, release, 1).IsIOError());
  ASSERT_EQ(1u, State().applied_vt_seq);
  ASSERT_TRUE(zk.nodes.contains(StagingPath(1)));

  ASSERT_TRUE(gc.DrainAdmittedPrefix({holder}, 10000, release).ok());
  EXPECT_FALSE(zk.nodes.contains(StagingPath(1)));
  EXPECT_FALSE(zk.nodes.contains(VtPath(1)));
  EXPECT_TRUE(zk.nodes.contains(StagingPath(2)));
  EXPECT_EQ(1u, State().scan_cursor_vt_seq);
  EXPECT_EQ((std::vector<uint64_t>{1}), released_seqs);
}

TEST_F(VersionBlockGcTest,
       TakeoverDoesNotProtectRegrantedBlocksWithOldStaging) {
  using spdk_env::BlockAllocatorGenerationTestPeer;
  constexpr ProcessIdentity dead{4, 41}, survivor{6, 61};
  spdk_env::BlockAllocEnvServer allocator(nullptr, {8}, {4, 6});
  ASSERT_EQ(
      8u, BlockAllocatorGenerationTestPeer::Grant(allocator, survivor).size());
  auto release = [&](uint64_t seq, const std::vector<uint64_t>& blocks,
                     uint32_t batch, bool final) {
    return allocator.ReleaseGcVersionBlocks(0, 1, seq, blocks, batch, final);
  };
  VersionBlockGcSlot primary(&zk, 1, 1, 0);
  ASSERT_TRUE(primary.InitializeLayout().ok());
  const auto holder = VersionBlockGcSlot::ComputeHolderName(6, 61);
  ASSERT_TRUE(primary.AdmitOrRegisterHolder(holder, 2).ok());
  for (uint64_t seq : {1, 2}) {
    StagingHandle handle;
    uint64_t sealed;
    ASSERT_TRUE(
        primary.StageRetiredBlocks(seq, Stage(seq), {seq, seq + 3}, 8, &handle)
            .ok());
    ASSERT_TRUE(primary.SealPending(handle, &sealed).ok());
    ASSERT_EQ(seq, sealed);
  }
  ASSERT_TRUE(primary.CommitPendingBatch({1, 2}).ok());
  // The allocator has freed VT 1, but the main dies before its GC checkpoint.
  zk.fail_set_once = primary.RootPath() + "/gc_state";
  ASSERT_TRUE(primary.ReclaimOnce({holder}, 8, release, 1).IsIOError());
  ASSERT_EQ((std::vector<uint64_t>{1, 4}),
            BlockAllocatorGenerationTestPeer::Grant(allocator, dead));

  VersionBlockGcSlot takeover(&zk, 1, 1, 0);
  ASSERT_TRUE(takeover.RecoverPrimary({1, 2}, {holder}, 8, release).ok());
  std::vector<uint64_t> candidates;
  ASSERT_TRUE(allocator.IsolateDeadProcessGrants(0, 1, dead, &candidates).ok());
  EXPECT_EQ((std::vector<uint64_t>{1, 4}), candidates);
  const auto staging = takeover.RootPath() + "/staging/";
  EXPECT_FALSE(zk.nodes.contains(staging + Stage(1)));
  EXPECT_TRUE(zk.nodes.contains(staging + Stage(2)));
  // As in dead-grant recovery, exclude live SSTs and all remaining staging.
  std::set<uint64_t> retained{1};
  for (uint64_t seq : {1, 2}) {
    auto it = zk.nodes.find(staging + Stage(seq) + "/chunk_0");
    if (it == zk.nodes.end()) continue;
    std::vector<uint64_t> offsets;
    ASSERT_TRUE(
        DecodeRetiredOffsetsFromChunks({it->second.data}, 1, 2, 8, &offsets)
            .ok());
    retained.insert(offsets.begin(), offsets.end());
  }
  std::erase_if(candidates,
                [&](uint64_t block) { return retained.contains(block); });
  ASSERT_TRUE(allocator.ReclaimDeadProcessBlocks(0, 1, dead, candidates).ok());
  ASSERT_TRUE(takeover.ReclaimOnce({holder}, 8, release, 0).ok());
  EXPECT_EQ((std::vector<uint64_t>{4}),
            BlockAllocatorGenerationTestPeer::Grant(allocator, survivor));
}

TEST_F(VersionBlockGcTest,
       EmptyVtAdvancesAllocatorAndCorruptStagingNeverReleases) {
  Seal(1, 1, {});
  Seal(2, 2, {20});
  ASSERT_TRUE(gc.CommitPendingBatch({1, 2}).ok());
  ASSERT_TRUE(gc.AdmitOrRegisterHolder(a, 2).ok());
  zk.nodes.at(StagingPath(2) + "/chunk_0").data.pop_back();
  EXPECT_TRUE(Reclaim({a}).IsCorruption());
  EXPECT_EQ(released_seqs, (std::vector<uint64_t>{1}));
  EXPECT_TRUE(released_blocks.empty());
  EXPECT_EQ(State().admission_floor_vt_seq, 2u);
  EXPECT_EQ(State().applied_vt_seq, 1u);
  EXPECT_TRUE(zk.nodes.contains(VtPath(2)));
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
