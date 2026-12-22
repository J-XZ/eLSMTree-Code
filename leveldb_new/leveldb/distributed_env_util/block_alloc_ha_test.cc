#include "distributed_env_util/distributed_env_server.h"
#include "distributed_env_util/const_value.h"
#include "gtest/gtest.h"

namespace spdk_env {
namespace {
using Op = ZkMultiOp;
using Server = BlockAllocEnvServer;
using std::string;

struct Crash {};

struct MockBlockAllocZkBackend final : BlockAllocZkBackend {
  struct Node {
    string data;
    int version = 0;
  };
  std::map<string, Node> nodes;
  bool fail = false;
  bool crash = false;
  size_t commits = 0;
  std::function<void()> on_acquire;

  Status EnsureParentPaths(const std::vector<string>& paths) override {
    for (const auto& path : paths) nodes.try_emplace(path);
    return Status::OK();
  }
  Status GetNodeDataWithStat(const string& path, string* data,
                             int32_t* v) override {
    if (!nodes.contains(path)) return Status::NotFound(path);
    *data = nodes.at(path).data;
    if (v) *v = nodes.at(path).version;
    return Status::OK();
  }
  Status GetChildren(const string& path, std::vector<string>* out) override {
    if (!nodes.contains(path)) return Status::NotFound(path);
    out->clear();
    for (const auto& [name, node] : nodes) {
      if (name.starts_with(path + "/") &&
          name.find('/', path.size() + 1) == string::npos)
        out->push_back(name.substr(path.size() + 1));
    }
    return Status::OK();
  }
  Status CreateNodeWithStat(const string& path, const string& data,
                            int32_t* v) override {
    if (on_acquire) on_acquire();
    auto s = MultiSync({{Op::kCreate, path, -1, data}});
    if (s.ok()) *v = 0;
    return s;
  }
  Status SetNodeDataWithVersion(const string& path, const string& data, int old,
                                int32_t* v) override {
    auto s = MultiSync({{Op::kSet, path, old, data}});
    if (s.ok()) *v = nodes.at(path).version;
    return s;
  }
  Status MultiSync(const std::vector<Op>& ops) override {
    auto next = nodes;
    bool commit = false;
    for (const auto& op : ops) {
      const auto& path = op.path;
      if (op.data.size() > BlockAllocStore::kMaxChunkBytes)
        return Status::InvalidArgument("oversize");
      if (op.type == Op::kCreate) {
        if (!next.contains(path.substr(0, path.rfind('/'))))
          return Status::NotFound(path);
        if (!next.emplace(path, Node{op.data}).second)
          return Status::InvalidArgument(path);
        continue;
      }
      if (!next.contains(path)) return Status::NotFound(path);
      auto& node = next.at(path);
      if (op.version >= 0 && op.version != node.version)
        return Status::Aborted("bad version");
      if (op.type == Op::kSet) {
        node = {op.data, node.version + 1};
        commit |= path.ends_with("/meta");
      }
      if (op.type == Op::kDelete) {
        auto it = next.lower_bound(path + "/");
        if (it != next.end() && it->first.starts_with(path + "/"))
          return Status::InvalidArgument("not empty");
        next.erase(path);
      }
    }
    if (commit && std::exchange(fail, false))
      return Status::IOError("before commit");
    nodes.swap(next);
    if (commit) {
      ++commits;
      if (std::exchange(crash, false)) throw Crash{};
    }
    return Status::OK();
  }
  Status FencedMultiSyncWithVersion(const string& path, int v,
                                    std::vector<Op> ops) override {
    ops.insert(ops.begin(), {Op::kCheck, path, v, {}});
    return MultiSync(ops);
  }
};

void Meta(BlockAllocRequestMetaPb* c, uint64_t id, uint64_t ack = 0) {
  c->set_caller_node_id(7);
  c->set_caller_boot_id(42);
  c->set_client_req_id(id);
  c->set_ack_req_id(ack);
}

MallocBlocksPbArg Request(uint64_t id) {
  MallocBlocksPbArg r;
  EncodeProcessIdentity({7, 42}, r.mutable_requester());
  Meta(r.mutable_req_meta(), id);
  r.set_expected_generation(1);
  r.set_expected_incarnation(1);
  return r;
}

const string base = "/elsm_block_alloc/slot_0/inc_1/";
}  // namespace

struct BlockAllocatorGenerationTestPeer : testing::Test {
  std::shared_ptr<MockBlockAllocZkBackend> zk =
      std::make_shared<MockBlockAllocZkBackend>();
  std::unique_ptr<Server> server;
  uint64_t epoch = 0;
  size_t count = 32;
  size_t threshold = 256;

  leveldb::Status Recover() {
    server = std::make_unique<Server>(zk, std::vector<uint64_t>{count, 32},
                                      std::set<uint32_t>{7, 8}, threshold);
    return server->RecoverFromPersistentStore("owner", &epoch);
  }

  GetBlockAllocSnapshotPbReply Snapshot() {
    GetBlockAllocSnapshotPbReply s;
    server->GetBlockAllocSnapshot(0, s);
    EXPECT_TRUE(s.status().empty()) << s.status();
    EXPECT_EQ(epoch, s.owner_epoch());
    s.clear_owner_epoch();
    return s;
  }

  MallocBlocksPbReply Grant(const MallocBlocksPbArg& r) {
    MallocBlocksPbReply reply;
    server->MallocBlocks(r, reply);
    return reply;
  }

  template <class RequestType, class Reply>
  void Replay(void (Server::*method)(const RequestType&, Reply&),
              const RequestType& r, Reply* reply) {
    const auto n = zk->commits;
    zk->crash = true;
    EXPECT_THROW((server.get()->*method)(r, *reply), Crash);
    const auto expected = reply->SerializeAsString();
    ASSERT_TRUE(reply->status().empty());
    ASSERT_TRUE(Recover().ok());
    auto before = Snapshot().SerializeAsString();
    reply->Clear();
    (server.get()->*method)(r, *reply);
    EXPECT_EQ(expected, reply->SerializeAsString());
    EXPECT_EQ(before, Snapshot().SerializeAsString());
    EXPECT_EQ(n + 1, zk->commits);
  }

  void CrashRecovery() {
    ASSERT_TRUE(Recover().ok());
    MallocBlocksPbReply grant;
    Replay(&Server::MallocBlocks, Request(1), &grant);
    ASSERT_EQ(32, grant.blocks_size());
    ReturnBlocksPbArg ret;
    ret.set_pool_incarnation(1);
    ret.set_recycle(true);
    Meta(ret.mutable_req_meta(), 2);
    *ret.mutable_returner() = grant.grant().owner();
    EncodeBlockReturnExtent({0, 2, DecodeBlockGrant(grant.grant())},
                            ret.add_extents());
    ReturnBlocksPbReply returned;
    Replay(&Server::ReturnBlocks, ret, &returned);
    ASSERT_EQ(2, returned.recycled_grant().id());
    ASSERT_TRUE(server->AuthorizeCommittedRetirement(0, 7).ok());
    RetireCommittedBlocksPbArg retire;
    retire.set_allocator_generation(1);
    retire.set_pool_incarnation(1);
    retire.set_recycle(true);
    retire.add_blocks(2);
    *retire.mutable_retiree() = ret.returner();
    Meta(retire.mutable_req_meta(), 3);
    RetireCommittedBlocksPbReply retired;
    Replay(&Server::RetireCommittedBlocks, retire, &retired);
    ASSERT_EQ(3, retired.recycled_grant().id());
    IsolateDeadProcessGrantsPbArg isolate;
    isolate.set_pool_incarnation(1);
    *isolate.mutable_dead_identity() = ret.returner();
    Meta(isolate.mutable_req_meta(), 4);
    IsolateDeadProcessGrantsPbReply isolated;
    Replay(&Server::IsolateRpc, isolate, &isolated);
    ASSERT_EQ(32, isolated.candidate_blocks_size());
    ReclaimDeadProcessBlocksPbArg reclaim;
    reclaim.set_pool_incarnation(1);
    *reclaim.mutable_dead_identity() = ret.returner();
    Meta(reclaim.mutable_req_meta(), 5);
    reclaim.add_unused_blocks(0);
    ReclaimDeadProcessBlocksPbReply reclaimed;
    Replay(&Server::ReclaimRpc, reclaim, &reclaimed);
    ReleaseGcVersionBlocksPbArg gc;
    gc.set_pool_incarnation(1);
    gc.set_vt_seq(9);
    gc.add_blocks(1);
    ReleaseGcVersionBlocksPbReply released;
    Replay(&Server::ReleaseGcVersionBlocksRpc, gc, &released);
    EXPECT_EQ(1, Snapshot().next_batch_index());
    gc.set_batch_index(1);
    gc.set_is_final_batch(true);
    gc.set_blocks(0, 2);
    Replay(&Server::ReleaseGcVersionBlocksRpc, gc, &released);
    EXPECT_EQ(9, Snapshot().applied_vt_seq());
    auto n = zk->commits;
    server->IsolateRpc(isolate, isolated);
    EXPECT_EQ(29, isolated.candidate_blocks_size());
    EXPECT_EQ(n, zk->commits);
    auto r = Request(6);
    EncodeProcessIdentity({8, 30}, r.mutable_requester());
    auto next = Grant(r);
    ASSERT_EQ(3, next.blocks_size());
    for (int i = 0; i < 3; ++i) EXPECT_EQ(i, next.blocks(i));
    auto before = Snapshot();
    ASSERT_EQ(2, before.grants_size());
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(before.SerializeAsString(), Snapshot().SerializeAsString());
  }

  void Failure() {
    ASSERT_TRUE(Recover().ok());
    auto before = Snapshot();
    zk->fail = true;
    EXPECT_FALSE(Grant(Request(1)).status().empty());
    auto check = [&] {
      GetBlockAllocSnapshotPbReply after;
      server->pools_[0].Snapshot(0, &after);
      EXPECT_EQ(before.SerializeAsString(), after.SerializeAsString());
    };
    check();
    ASSERT_TRUE(Recover().ok());
    ASSERT_EQ(32, Grant(Request(1)).blocks_size());
    before = Snapshot();
    EXPECT_TRUE(
        server->ReleaseGcVersionBlocks(0, 1, 7, {32}, 0, false).IsAborted());
    check();
    zk->fail = true;
    EXPECT_FALSE(server->ReleaseGcVersionBlocks(0, 1, 8, {2}, 0, false).ok());
    check();
    ASSERT_TRUE(Recover().ok());
    check();
  }

  void Roles() {
    zk->on_acquire = [&] {
      EXPECT_EQ(kBlockAllocRecoveringStatus, Grant(Request(1)).status());
    };
    ASSERT_TRUE(Recover().ok());
    auto query = Request(1);
    query.set_query_generation_only(true);
    EXPECT_EQ(1, Grant(query).allocator_generation());
    EXPECT_EQ(0, Snapshot().grants_size());
    EXPECT_EQ(0, zk->commits);
    server->SetSlotRebuilding(0, true);
    EXPECT_EQ(kBlockAllocRebuildingStatus, Grant(Request(1)).status());
    auto other = Request(1);
    other.set_which_copy(1);
    EXPECT_EQ(32, Grant(other).blocks_size());
    server->SetSlotRebuilding(0, false);
    ReportBlockUsedPbArg r;
    r.set_allocator_generation(1);
    r.set_pool_incarnation(1);
    *r.mutable_reporter() = query.requester();
    r.add_blocks(3);
    ReportBlockUsedPbReply reply;
    server->ReportBlockUsed(r, reply);
    ASSERT_TRUE(reply.status().empty());
    auto old = std::move(server);
    const auto previous = epoch;
    zk->nodes.erase(kBlobfsProxyBlockAllocOwnerZkNode);
    zk->nodes[kBlobfsProxyBlockAllocOwnerZkNode] = {"new owner", 0};
    ASSERT_TRUE(Recover().ok());
    EXPECT_GT(epoch, previous);
    MallocBlocksPbReply stale;
    old->MallocBlocks(Request(1), stale);
    EXPECT_EQ(kBlockAllocNotActiveStatus, stale.status());
    old->MallocBlocks(query, stale);
    EXPECT_EQ(kBlockAllocNotActiveStatus, stale.status());
    server->ReportBlockUsed(r, reply);
    ASSERT_TRUE(reply.status().empty());
    r.add_blocks(4);
    server->ReportBlockUsed(r, reply);
    EXPECT_FALSE(reply.status().empty());
    EXPECT_EQ(2, zk->commits);
    server->StepDownToStandby();
    EXPECT_EQ(kBlockAllocNotActiveStatus, Grant(Request(1)).status());
  }

  void Watermarks() {
    ASSERT_TRUE(Recover().ok());
    auto first = Grant(Request(1));
    ASSERT_EQ(32, first.blocks_size());
    for (int i = 2; i <= 260; ++i)
      ASSERT_TRUE(Grant(Request(i)).status().empty());
    ASSERT_TRUE(zk->nodes.contains(base + "ckpt_meta"));
    EXPECT_FALSE(zk->nodes.contains(base + "wal/256"));
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(first.SerializeAsString(), Grant(Request(1)).SerializeAsString());
    auto changed = Request(1);
    EncodeProcessIdentity({8, 20}, changed.mutable_requester());
    EXPECT_NE(string::npos, Grant(changed).status().find("digest mismatch"));
    auto ack = Request(261);
    ack.mutable_req_meta()->set_ack_req_id(1);
    EXPECT_TRUE(Grant(ack).status().empty());
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(kBlockAllocStaleReqStatus, Grant(Request(1)).status());
    EXPECT_TRUE(Grant(Request(2)).status().empty());
    EXPECT_EQ(260, server->pools_[0].cache.size());
    zk->nodes.erase(base + "wal/258");
    EXPECT_TRUE(Recover().IsCorruption());
    EXPECT_EQ(kBlockAllocNotActiveStatus, Grant(Request(262)).status());
  }

  void Reset() {
    ASSERT_TRUE(Recover().ok());
    ASSERT_EQ(32, Grant(Request(1)).blocks_size());
    auto old = server->pools_[0].Checkpoint(0);
    ResetSlotAllocatorPbArg r;
    r.set_storage_generation(5);
    r.set_members_digest("members");
    r.set_expected_generation(1);
    r.set_expected_incarnation(1);
    Meta(r.mutable_req_meta(), 2, 1);
    server->SetSlotRebuilding(0, true);
    EXPECT_EQ(kBlockAllocRebuildingStatus, Grant(Request(3)).status());
    ResetSlotAllocatorPbReply reply;
    zk->crash = true;
    EXPECT_THROW(server->ResetSlotAllocatorRpc(r, reply), Crash);
    ASSERT_TRUE(Recover().ok());
    Meta(r.mutable_req_meta(), 3);
    server->ResetSlotAllocatorRpc(r, reply);
    ASSERT_TRUE(reply.ok()) << reply.status();
    EXPECT_EQ(2, reply.new_generation());
    EXPECT_EQ(2, reply.new_incarnation());
    EXPECT_EQ(2, zk->commits);
    EXPECT_TRUE(
        server->store_
            .WriteCheckpoint(0, 1, 1, old, server->owner_epoch_zk_version_)
            .ok());
    EXPECT_FALSE(zk->nodes.contains(base + "wal/1"));
    EXPECT_TRUE(zk->nodes.contains("/elsm_block_alloc/slot_0/inc_2/wal/1"));
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(0, Snapshot().grants_size());
    EXPECT_FALSE(Grant(Request(4)).status().empty());
    auto fresh = Request(1);
    fresh.set_expected_generation(2);
    fresh.set_expected_incarnation(2);
    EXPECT_EQ(32, Grant(fresh).blocks_size());
    r.set_expected_generation(2);
    r.set_expected_incarnation(2);
    server->ResetSlotAllocatorRpc(r, reply);
    ASSERT_TRUE(reply.ok());
    EXPECT_EQ(2, reply.new_incarnation());
    EXPECT_EQ(32, Snapshot().block_count());
    EXPECT_EQ(1, Snapshot().grants_size());
    r.set_expected_generation(1);
    r.set_expected_incarnation(1);
    r.set_members_digest("different");
    server->ResetSlotAllocatorRpc(r, reply);
    EXPECT_FALSE(reply.ok());
  }

  void Chunks() {
    count = 144000;
    threshold = 25;
    ASSERT_TRUE(Recover().ok());
    for (int i = 1; i <= 24; ++i)
      ASSERT_EQ(6000, Grant(Request(i)).blocks_size());
    ReleaseGcVersionBlocksPbArg gc;
    gc.set_pool_incarnation(1);
    gc.set_vt_seq(1);
    gc.set_is_final_batch(true);
    for (uint64_t i = 0; i < count; i += 2) gc.add_blocks(i);
    ReleaseGcVersionBlocksPbReply released;
    zk->crash = true;
    EXPECT_THROW(server->ReleaseGcVersionBlocksRpc(gc, released), Crash);
    ASSERT_TRUE(zk->nodes.contains(base + "wal/25_c/1"));
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(count, Snapshot().allocated_rle_blocks_size());
    std::vector<uint64_t> unused;
    ASSERT_TRUE(server->IsolateDeadProcessGrants(0, 1, {7, 42}, &unused).ok());
    ASSERT_EQ(count / 2, unused.size());
    ASSERT_TRUE(zk->nodes.contains(base + "ckpt/26/chunk_1"));
    EXPECT_FALSE(zk->nodes.contains(base + "wal/25_c"));
    auto before = Snapshot().SerializeAsString();
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(before, Snapshot().SerializeAsString());
    ASSERT_TRUE(server->ReclaimDeadProcessBlocks(0, 1, {7, 42}, unused).ok());
    ASSERT_TRUE(zk->nodes.contains(base + "wal/27_c/1"));
    ASSERT_TRUE(Recover().ok());
    EXPECT_EQ(0, Snapshot().allocated_rle_blocks_size());
    EXPECT_EQ(0, Snapshot().grants_size());
    const auto chunk_path = base + "wal/27_c/1";
    zk->nodes.at(chunk_path).data[0] ^= 1;
    EXPECT_TRUE(Recover().IsCorruption());
    zk->nodes.at(chunk_path).data[0] ^= 1;
    zk->nodes.at(base + "ckpt/26/chunk_1").data[0] ^= 1;
    EXPECT_TRUE(Recover().IsCorruption());
  }
};

TEST_F(BlockAllocatorGenerationTestPeer, RejectsBeforeCommit) { Failure(); }
TEST_F(BlockAllocatorGenerationTestPeer, ReplaysExactGrantsAndCursors) {
  CrashRecovery();
}
TEST_F(BlockAllocatorGenerationTestPeer, FencesRolesAndReadOnlyQueries) {
  Roles();
}
TEST_F(BlockAllocatorGenerationTestPeer, EvictsOnlyAcknowledgedAndDetectsGap) {
  Watermarks();
}
TEST_F(BlockAllocatorGenerationTestPeer, ResetsOnceAndScopesCleanup) {
  Reset();
}
TEST_F(BlockAllocatorGenerationTestPeer, ChunksAndChecksums) { Chunks(); }

}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
