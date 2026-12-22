#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_server.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/large_binary_file_manager.h"

#include "gtest/gtest.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <future>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

namespace spdk_env {
BlobfsFileEnvServer::BlobfsFileEnvServer(
    std::unique_ptr<BlockAllocEnvServer> allocator)
    : block_alloc_(std::move(allocator)),
      blobfs_partition_count_(0),
      blobfs_layout_publish_(false),
      self_member_{},
      session_epoch_(0),
      app_manager_(nullptr),
      zk_client_(nullptr) {}

DistributedEnvClient::DistributedEnvClient(ZkChildrenWatch& watch)
    : zk_client_(nullptr), members_watch_(watch) {}

struct BlockAllocatorGenerationTestPeer {
  static void MergeAcknowledgedBlocks(LargeBinaryFileAllocatorClient& client,
                                      const std::vector<uint64_t>& blocks) {
    std::lock_guard lock(*client.m_);
    client.MergeFreeBlocksLocked(blocks);
  }

  static void InitializeClient(LargeBinaryFileAllocatorClient& client,
                               uint64_t generation) {
    std::lock_guard lock(*client.m_);
    client.inited_ = true;
    client.block_cnt_ = kBlockCntEachTimeAllocate;
    client.SetGenerationLocked(generation);
  }

  static constexpr leveldb::ProcessIdentity kWorker{7, 100};
  static constexpr leveldb::ProcessIdentity kManager{9, 100};
  static constexpr leveldb::ProcessIdentity kNext{9, 101};

  static void InitServer(BlockAllocEnvServer& server) {
    server.compute_nodes_ = {kWorker.physical_node_id,
                             kManager.physical_node_id};
    for (auto& pool : server.pools_) {
      pool.allocator =
          LargeBinaryFileAllocatorServer(kBlockCntEachTimeAllocate);
    }
  }

  static MallocBlocksPbReply Grant(BlockAllocEnvServer& server,
                                   leveldb::ProcessIdentity owner,
                                   bool query_only = false, uint64_t pool = 0) {
    MallocBlocksPbArg arg;
    arg.set_which_copy(pool);
    arg.set_query_generation_only(query_only);
    EncodeProcessIdentity(owner, arg.mutable_requester());
    MallocBlocksPbReply reply;
    server.MallocBlocks(arg, reply);
    EXPECT_TRUE(reply.status().empty()) << reply.status();
    return reply;
  }

  static ReportBlockUsedPbReply MarkUsed(BlockAllocEnvServer& server,
                                         uint64_t generation, uint64_t block) {
    ReportBlockUsedPbArg arg;
    arg.set_allocator_generation(generation);
    arg.add_blocks(block);
    EncodeProcessIdentity(kWorker, arg.mutable_reporter());
    ReportBlockUsedPbReply reply;
    server.ReportBlockUsed(arg, reply);
    return reply;
  }

  static ReturnBlocksPbReply Return(
      BlockAllocEnvServer& server, leveldb::ProcessIdentity returner,
      const std::vector<BlockReturnExtent>& extents, bool recycle = false) {
    ReturnBlocksPbArg arg;
    arg.set_recycle(recycle);
    EncodeProcessIdentity(returner, arg.mutable_returner());
    for (const auto& extent : extents)
      EncodeBlockReturnExtent(extent, arg.add_extents());
    ReturnBlocksPbReply reply;
    server.ReturnBlocks(arg, reply);
    return reply;
  }

  static void ExerciseAllocatorRpc() {
    // Only the disk layout is synthetic. Use production handlers and pools.
    struct Server : BlockAllocEnvServer {
      Server() : BlockAllocEnvServer(2) {}
      uint64_t LoadSlotBlockCount(uint64_t slot) override {
        return slot == 1 ? kBlockCntEachTimeAllocate : 0;
      }
    };
    BlobfsFileEnvServer proxy(std::make_unique<Server>());
    auto& server = *proxy.block_alloc_;
    InitServer(server);
    auto* listener = proxy.StartFileRpc_("");
    auto channel = listener->InProcessChannel(grpc::ChannelArguments());
    auto stub = XzxzServiceTest::NewStub(channel);
    auto rpc = [&](auto method, const auto& arg, auto* reply) {
      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() +
                           std::chrono::seconds(5));
      reply->Clear();
      const auto status = (stub.get()->*method)(&context, arg, reply);
      EXPECT_TRUE(status.ok()) << status.error_message();
    };
    using Stub = XzxzServiceTest::Stub;
    MallocBlocksPbArg alloc;
    EncodeProcessIdentity(kWorker, alloc.mutable_requester());
    MallocBlocksPbReply grant;
    rpc(&Stub::MallocBlocksPb, alloc, &grant);
    ASSERT_EQ(grant.blocks_size(), kBlockCntEachTimeAllocate);
    ReportBlockUsedPbArg used;
    used.set_allocator_generation(grant.allocator_generation());
    used.set_pool_incarnation(grant.pool_incarnation());
    *used.mutable_reporter() = alloc.requester();
    used.add_blocks(grant.blocks(0));
    ReportBlockUsedPbReply reported;
    rpc(&Stub::ReportBlockUsedPb, used, &reported);
    ASSERT_TRUE(reported.status().empty());
    GetBlockAllocSnapshotPbReply snapshot;
    rpc(&Stub::GetBlockAllocSnapshotPb, GetBlockAllocSnapshotPbArg{},
        &snapshot);
    ASSERT_TRUE(snapshot.status().empty());
    ASSERT_EQ(snapshot.grants_size(), 1);
    EXPECT_EQ(snapshot.grants(0).grant_id(), grant.grant().id());
    ReturnBlocksPbArg release;
    EncodeProcessIdentity(kWorker, release.mutable_returner());
    EncodeBlockReturnExtent({0, 1, DecodeBlockGrant(grant.grant())},
                            release.add_extents());
    ReturnBlocksPbReply returned;
    rpc(&Stub::ReturnBlocksPb, release, &returned);
    ASSERT_TRUE(returned.status().empty());

    RetireCommittedBlocksPbArg retire;
    EncodeProcessIdentity(kManager, retire.mutable_retiree());
    retire.set_allocator_generation(1);
    retire.add_blocks(1);
    RetireCommittedBlocksPbReply retired;
    rpc(&Stub::RetireCommittedBlocksPb, retire, &retired);
    ASSERT_FALSE(retired.status().empty());
    AuthorizeCommittedRetirementPbArg auth;
    auth.set_node_id(kManager.physical_node_id);
    AuthorizeCommittedRetirementPbReply authorized;
    auth.set_slot(2);
    rpc(&Stub::AuthorizeCommittedRetirementPb, auth, &authorized);
    EXPECT_FALSE(authorized.status().empty());
    auth.set_slot(0);
    rpc(&Stub::AuthorizeCommittedRetirementPb, auth, &authorized);
    ASSERT_TRUE(authorized.status().empty());
    rpc(&Stub::RetireCommittedBlocksPb, retire, &retired);
    ASSERT_TRUE(retired.status().empty());

    IsolateDeadProcessGrantsPbArg isolate;
    EncodeProcessIdentity(kWorker, isolate.mutable_dead_identity());
    isolate.set_pool_incarnation(grant.pool_incarnation());
    IsolateDeadProcessGrantsPbReply isolated;
    rpc(&Stub::IsolateDeadProcessGrantsPb, isolate, &isolated);
    ASSERT_EQ(isolated.candidate_blocks_size(), grant.blocks_size() - 2);
    ReclaimDeadProcessBlocksPbArg reclaim;
    EncodeProcessIdentity(kWorker, reclaim.mutable_dead_identity());
    reclaim.set_pool_incarnation(grant.pool_incarnation());
    reclaim.add_unused_blocks(2);
    ReclaimDeadProcessBlocksPbReply reclaimed;
    rpc(&Stub::ReclaimDeadProcessBlocksPb, reclaim, &reclaimed);
    ASSERT_TRUE(reclaimed.status().empty());

    ReleaseGcVersionBlocksPbArg gc;
    gc.set_pool_incarnation(grant.pool_incarnation());
    gc.set_vt_seq(17);
    gc.add_blocks(3);
    gc.set_is_final_batch(true);
    ReleaseGcVersionBlocksPbReply released;
    rpc(&Stub::ReleaseGcVersionBlocksPb, gc, &released);
    ASSERT_TRUE(released.status().empty());
    EncodeProcessIdentity(kManager, alloc.mutable_requester());
    rpc(&Stub::MallocBlocksPb, alloc, &grant);
    ASSERT_EQ(grant.blocks_size(), 4);
    stub = XzxzServiceTest::NewStub(channel);
    rpc(&Stub::ReleaseGcVersionBlocksPb, gc, &released);
    ASSERT_TRUE(released.status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({0, 1, 2, 3}));

    alloc.set_which_copy(1);
    rpc(&Stub::MallocBlocksPb, alloc, &grant);
    ASSERT_FALSE(server.pools_[1].grants.empty());
    auto reset = [&](uint64_t slot) {
      ResetSlotAllocatorPbArg arg;
      arg.set_slot(slot);
      ResetSlotAllocatorPbReply reply;
      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() +
                           std::chrono::seconds(5));
      return stub->ResetSlotAllocatorPb(&context, arg, &reply).ok() &&
             reply.ok();
    };
    EXPECT_FALSE(reset(0));
    EXPECT_FALSE(reset(2));
    ASSERT_TRUE(reset(1));
    EXPECT_TRUE(server.pools_[1].grants.empty());
    EXPECT_EQ(server.pools_[0].generation, 1u);
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({0, 1, 2, 3}));
    alloc.set_query_generation_only(true);
    MallocBlocksPbReply after;
    rpc(&Stub::MallocBlocksPb, alloc, &after);
    EXPECT_EQ(after.allocator_generation(), grant.allocator_generation() + 1);
    EXPECT_EQ(after.pool_incarnation(), grant.pool_incarnation() + 1);
    // Null credentials produce a failed channel without opening a socket.
    stub = XzxzServiceTest::NewStub(grpc::CreateChannel("unused", nullptr));
    EXPECT_FALSE(reset(1));
  }

  static void ExerciseGeneration() {
    BlockAllocEnvServer server(2);
    InitServer(server);
    LargeBinaryFileAllocatorClient client(
        LargeBinaryFileAllocatorClient::ForTest{}, {});
    EXPECT_EQ(client.AllocatorGeneration(), 1u);

    const auto before = Grant(server, kWorker);
    ASSERT_EQ(before.blocks_size(), 6000);
    EXPECT_EQ(before.allocator_generation(), 1u);
    EXPECT_EQ(before.pool_incarnation(), 1u);

    ASSERT_TRUE(server.InstallSlotAllocator(0, kBlockCntEachTimeAllocate));
    const auto query = Grant(server, kWorker, true);
    EXPECT_TRUE(query.blocks().empty());
    EXPECT_EQ(query.allocator_generation(), 2u);
    EXPECT_EQ(query.pool_incarnation(), 2u);
    EXPECT_EQ(Grant(server, kWorker, true, 1).allocator_generation(), 1u);

    auto reply = MarkUsed(server, before.allocator_generation(), 0);
    EXPECT_FALSE(reply.status().empty());
    EXPECT_EQ(reply.allocator_generation(), 2u);
    reply = MarkUsed(server, 0, 0);
    EXPECT_FALSE(reply.status().empty());
    EXPECT_EQ(reply.allocator_generation(), 2u);

    const auto live = Grant(server, kNext);
    ASSERT_EQ(live.blocks_size(), 6000);
    auto stale =
        Return(server, kManager, {{0, 1, DecodeBlockGrant(before.grant())}});
    EXPECT_FALSE(stale.status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({0}));
    reply = MarkUsed(server, query.allocator_generation(), 0);
    EXPECT_TRUE(reply.status().empty()) << reply.status();
    EXPECT_EQ(reply.allocator_generation(), 2u);
  }

  static void ExerciseCrossNodeReturn() {
    BlockAllocEnvServer server(1);
    InitServer(server);
    const auto reply = Grant(server, kWorker);
    ASSERT_EQ(reply.blocks_size(), 6000);
    const auto grant = DecodeBlockGrant(reply.grant());
    EXPECT_TRUE(grant.owner == kWorker);
    const BlockReturnExtent authorized{4, 3, grant};
    auto unauthorized = authorized;
    unauthorized.start = 7;
    unauthorized.grant.owner = kManager;
    EXPECT_FALSE(
        Return(server, kManager, {authorized, unauthorized}).status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({4, 5, 6, 7}));

    EXPECT_TRUE(Return(server, kManager, {authorized}).status().empty());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({4}));
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({3, 7}));
    const auto regrant = Grant(server, kNext);
    ASSERT_EQ(regrant.blocks_size(), 3);
    ASSERT_EQ(regrant.blocks(0), 4u);
    ASSERT_NE(regrant.grant().id(), grant.id);
    EXPECT_FALSE(Return(server, kManager, {authorized}).status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({4, 5, 6}));
  }

  static void ExerciseCommittedRetirement() {
    BlockAllocEnvServer server(1);
    InitServer(server);
    ASSERT_TRUE(MarkUsed(server, 1, 5).status().empty());
    EXPECT_FALSE(Return(server, kWorker, {{5, 1, {}}}).status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({5}));

    RetireCommittedBlocksPbArg arg;
    arg.set_allocator_generation(1);
    arg.add_blocks(5);
    RetireCommittedBlocksPbReply reply;
    EncodeProcessIdentity(kWorker, arg.mutable_retiree());
    server.RetireCommittedBlocks(arg, reply);
    EXPECT_FALSE(reply.status().empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({5}));

    arg.set_recycle(true);
    server.AuthorizeCommittedRetirement(0, kManager.physical_node_id);
    EncodeProcessIdentity(kManager, arg.mutable_retiree());
    reply.Clear();
    server.RetireCommittedBlocks(arg, reply);
    ASSERT_TRUE(reply.status().empty()) << reply.status();
    ASSERT_TRUE(reply.has_recycled_grant());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({5}));
    EXPECT_TRUE(Return(server, kManager,
                       {{5, 1, DecodeBlockGrant(reply.recycled_grant())}})
                    .status()
                    .empty());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({5}));
  }

  static void ExerciseDeadGrantIsolation() {
    BlockAllocEnvServer server(1);
    InitServer(server);
    const auto grant = Grant(server, kWorker);
    const auto pool = grant.pool_incarnation();
    ASSERT_EQ(6000, grant.blocks_size());
    const auto owner = DecodeBlockGrant(grant.grant());
    ASSERT_TRUE(Return(server, kWorker, {{0, 10, owner}, {14, 5986, owner}})
                    .status()
                    .empty());
    const auto other_grant = Grant(server, kManager);
    ASSERT_EQ(5996, other_grant.blocks_size());

    std::vector<uint64_t> candidates;
    EXPECT_TRUE(
        server.IsolateDeadProcessGrants(0, pool + 1, kWorker, &candidates)
            .IsAborted());
    ASSERT_TRUE(
        server.IsolateDeadProcessGrants(0, pool, kWorker, &candidates).ok());
    EXPECT_EQ((std::vector<uint64_t>{10, 11, 12, 13}), candidates);
    EXPECT_FALSE(Return(server, kWorker, {{10, 1, owner}}).status().empty());
    MallocBlocksPbArg late;
    EncodeProcessIdentity(kWorker, late.mutable_requester());
    MallocBlocksPbReply rejected;
    server.MallocBlocks(late, rejected);
    EXPECT_FALSE(rejected.status().empty());
    EXPECT_EQ(0, rejected.blocks_size());
    EXPECT_TRUE(
        server.ReclaimDeadProcessBlocks(0, pool, kWorker, {9, 10}).IsAborted());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({10, 11, 12, 13}));

    const std::set<uint64_t> reachable{11, 12};
    std::vector<uint64_t> unused;
    std::set_difference(candidates.begin(), candidates.end(), reachable.begin(),
                        reachable.end(), std::back_inserter(unused));
    ASSERT_EQ((std::vector<uint64_t>{10, 13}), unused);
    ASSERT_TRUE(server.ReclaimDeadProcessBlocks(0, pool, kWorker, unused).ok());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({11, 12}));
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({10}));
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({13}));
    const auto reassigned = Grant(server, kManager);
    EXPECT_EQ((std::vector<uint64_t>{10, 13}),
              (std::vector<uint64_t>{reassigned.blocks().begin(),
                                     reassigned.blocks().end()}));
    EXPECT_TRUE(
        server.ReclaimDeadProcessBlocks(0, pool, kWorker, unused).IsAborted());
    ASSERT_TRUE(
        server.IsolateDeadProcessGrants(0, pool, kWorker, &candidates).ok());
    EXPECT_EQ((std::vector<uint64_t>{11, 12}), candidates);
  }

  static void ExerciseDeadGrantConcurrentGcRace() {
    BlockAllocEnvServer server(1);
    InitServer(server);
    const auto grant = Grant(server, kWorker);
    const auto pool = grant.pool_incarnation();
    const auto owner = DecodeBlockGrant(grant.grant());
    ASSERT_TRUE(Return(server, kWorker, {{0, 10, owner}, {14, 5986, owner}})
                    .status()
                    .empty());
    ASSERT_EQ(5996, Grant(server, kManager).blocks_size());

    std::vector<uint64_t> stale_candidates;
    ASSERT_TRUE(
        server.IsolateDeadProcessGrants(0, pool, kWorker, &stale_candidates)
            .ok());
    ASSERT_EQ((std::vector<uint64_t>{10, 11, 12, 13}), stale_candidates);

    ASSERT_TRUE(server.ReleaseGcVersionBlocks(0, pool, 1, {11}).ok());
    const auto reused = Grant(server, kNext);
    ASSERT_EQ((std::vector<uint64_t>{11}),
              (std::vector<uint64_t>{reused.blocks().begin(),
                                     reused.blocks().end()}));

    EXPECT_TRUE(server.ReclaimDeadProcessBlocks(0, pool, kWorker, {10, 11, 13})
                    .IsAborted());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({10, 11, 12, 13}));

    std::vector<uint64_t> refreshed;
    ASSERT_TRUE(
        server.IsolateDeadProcessGrants(0, pool, kWorker, &refreshed).ok());
    ASSERT_EQ((std::vector<uint64_t>{10, 12, 13}), refreshed);
    ASSERT_TRUE(
        server.ReclaimDeadProcessBlocks(0, pool, kWorker, {10, 13}).ok());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({11, 12}));
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({10}));
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({13}));
  }

  static void ExerciseGcRelease() {
    BlockAllocEnvServer server(2);
    InitServer(server);
    const auto first = Grant(server, kWorker);
    ASSERT_EQ(first.blocks_size(), 6000);
    const uint64_t incarnation = first.pool_incarnation();
    EXPECT_TRUE(server.ReleaseGcVersionBlocks(0, incarnation, 17, {2, 2}).ok());
    const auto promoted = Grant(server, kManager, true);
    EXPECT_EQ(promoted.pool_incarnation(), incarnation);
    EXPECT_EQ(promoted.allocator_generation(), first.allocator_generation());
    const auto next = Grant(server, kNext);
    ASSERT_EQ(next.blocks_size(), 1);
    EXPECT_EQ(next.blocks(0), 2u);
    EXPECT_TRUE(server.ReleaseGcVersionBlocks(0, incarnation, 17, {2}).ok());
    EXPECT_TRUE(server.ReleaseGcVersionBlocks(0, incarnation, 16, {2}).ok());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({2}));
    ASSERT_TRUE(MarkUsed(server, 1, 3).status().empty());
    EXPECT_TRUE(server.ReleaseGcVersionBlocks(0, incarnation, 19, {3, 6000})
                    .IsAborted());
    EXPECT_TRUE(server.ReleaseGcVersionBlocks(0, incarnation, 19, {3}).ok());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({3}));

    ASSERT_TRUE(server.InstallSlotAllocator(0, kBlockCntEachTimeAllocate));
    const auto rebuilt = Grant(server, kNext);
    EXPECT_NE(rebuilt.pool_incarnation(), incarnation);
    EXPECT_TRUE(
        server.ReleaseGcVersionBlocks(0, incarnation, 20, {2}).IsAborted());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({2}));
    EXPECT_TRUE(
        server.ReleaseGcVersionBlocks(0, rebuilt.pool_incarnation(), 1, {2})
            .ok());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({2}));
  }

  static void ExerciseGcReleaseBatches() {
    BlockAllocEnvServer server(1);
    InitServer(server);
    const auto grant = Grant(server, kWorker);
    ASSERT_EQ(grant.blocks_size(), 6000);
    const auto incarnation = grant.pool_incarnation();

    const auto release = [&](uint64_t seq, uint64_t block, uint32_t index,
                             bool final) {
      ReleaseGcVersionBlocksPbArg arg;
      arg.set_which_copy(0);
      arg.set_pool_incarnation(incarnation);
      arg.set_vt_seq(seq);
      arg.add_blocks(block);
      arg.set_batch_index(index);
      arg.set_is_final_batch(final);
      ReleaseGcVersionBlocksPbReply reply;
      server.ReleaseGcVersionBlocksRpc(arg, reply);
      return reply.status();
    };
    EXPECT_NE(release(17, 4, 1, true).find("out-of-order GC batch index"),
              std::string::npos);
    ASSERT_TRUE(release(17, 3, 0, false).empty());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({3}));
    EXPECT_EQ(server.pools_[0].applied_vt_seq, 0u);
    EXPECT_NE(release(18, 4, 0, true).find("out-of-order GC VT sequence"),
              std::string::npos);
    EXPECT_NE(release(17, 4, 2, true).find("out-of-order GC batch index"),
              std::string::npos);
    ASSERT_TRUE(
        MarkUsed(server, grant.allocator_generation(), 3).status().empty());
    EXPECT_TRUE(release(17, 3, 0, false).empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({3, 4}));
    ASSERT_TRUE(release(17, 4, 1, true).empty());
    EXPECT_FALSE(server.pools_[0].allocator.BlocksAreUsed({4}));
    EXPECT_EQ(server.pools_[0].applied_vt_seq, 17u);
    ASSERT_TRUE(
        MarkUsed(server, grant.allocator_generation(), 4).status().empty());
    EXPECT_TRUE(release(17, 4, 1, true).empty());
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({3, 4}));

    ASSERT_TRUE(release(18, 5, 0, false).empty());
    ASSERT_TRUE(server.InstallSlotAllocator(0, kBlockCntEachTimeAllocate));
    EXPECT_EQ(server.pools_[0].in_progress_vt_seq, 0u);
    EXPECT_EQ(server.pools_[0].next_batch_index, 0u);
    EXPECT_NE(
        release(18, 6, 1, true).find("allocator pool incarnation mismatch"),
        std::string::npos);
  }

  static void ExerciseAsyncReturn() {
    using namespace std::chrono_literals;
    BlockAllocEnvServer server(1);
    InitServer(server);
    const auto grant_reply = Grant(server, kWorker);
    ASSERT_EQ(grant_reply.blocks_size(), 6000);
    const auto grant = DecodeBlockGrant(grant_reply.grant());
    LargeBinaryFileAllocatorClient client(
        LargeBinaryFileAllocatorClient::ForTest{}, {}, 0);
    std::promise<void> first_entered;
    std::promise<void> allow_first;
    auto release = allow_first.get_future();
    std::vector<std::vector<BlockReturnExtent>> batches;
    std::set<uint64_t> drained;
    client.testing_return_ = [&](const auto& extents, bool recycle,
                                 BlockGrant* recycled) {
      batches.push_back(extents);
      if (!recycle) {
        for (const auto& e : extents)
          for (uint64_t i = 0; i < e.count; ++i)
            EXPECT_TRUE(drained.insert(e.start + i).second);
      }
      if (batches.size() == 1) {
        first_entered.set_value();
        if (release.wait_for(5s) != std::future_status::ready) {
          return leveldb::Status::IOError("timed out waiting for test");
        }
      }
      auto reply = Return(server, kWorker, extents, recycle);
      if (!reply.status().empty())
        return leveldb::Status::Aborted(reply.status());
      if (recycle) *recycled = DecodeBlockGrant(reply.recycled_grant());
      return leveldb::Status::OK();
    };

    client.InitializeGeneration(0);
    client.QueueReturnExtents({{20, 1, grant}});
    EXPECT_EQ(first_entered.get_future().wait_for(2s),
              std::future_status::ready);
    client.QueueReturnExtents({{21, 1, grant}});
    client.QueueReturnExtents({{22, 2, grant}});
    EXPECT_TRUE(server.pools_[0].allocator.BlocksAreUsed({20, 21, 22, 23}));
    EXPECT_EQ(client.TestingCachedBlockCount(), 0u);
    {
      std::lock_guard lock(*client.m_);
      RecordBlockGrantExtents(client.local_grants_, {18, 19, 26}, grant);
      client.MergeFreeBlocksLocked({18, 19, 26});
    }
    allow_first.set_value();
    client.StopReturningBlocks();
    EXPECT_EQ(client.TestingCachedBlockCount(), 0u);
    EXPECT_EQ(drained, (std::set<uint64_t>{18, 19, 20, 21, 22, 23, 26}));
    EXPECT_EQ(server.pools_[0].allocator.FindFreeBlocks(8),
              (std::vector<uint64_t>{18, 19, 20, 21, 22, 23, 26}));
    EXPECT_FALSE(Return(server, kWorker, {{20, 1, grant}}).status().empty());
  }

  static void ExerciseRouter() {
    ZkChildrenWatch watch;
    DistributedEnvClient client(watch);
    client.allocator_identity_ = kWorker;
    client.copy_cnt_ = 2;
    auto& slots = client.large_binary_file_allocator_client_for_each_copy_;
    slots.reserve(2);
    for (int i = 0; i < 2; ++i) {
      slots.emplace_back(LargeBinaryFileAllocatorClient::ForTest{},
                         LargeBinaryFileAllocatorClient::FetchBatchFn{});
      slots.back().TestingSetQueryGenerationFn(
          [](uint64_t slot) { return slot + 7; });
    }
    client.SetAllocatorIdentity(kWorker);
    client.SetAllocatorIdentity(kWorker);
    for (int i = 0; i < 2; ++i) {
      EXPECT_EQ(slots[i].AllocatorGeneration(), i + 7);
      EXPECT_TRUE(slots[i].return_worker_.joinable());
    }

    MallocBlocksPbArg arg;
    arg.set_expected_incarnation(7);
    MallocBlocksPbReply reply;
    int attempts = 0;
    auto status =
        client.RetryBlockAllocRpc(arg, reply, [&](bool refresh, auto) {
          EXPECT_EQ(refresh, attempts != 0);
          EXPECT_EQ(arg.req_meta().client_req_id(), 1);
          EXPECT_EQ(arg.req_meta().caller_boot_id(), kWorker.boot_inc);
          EXPECT_EQ(arg.req_meta().ack_req_id(), 0);
          if (++attempts == 1)
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "lost");
          if (attempts == 2) reply.set_status(kBlockAllocNotActiveStatus);
          if (attempts == 3) reply.set_status(kBlockAllocRecoveringStatus);
          return grpc::Status();
        });
    ASSERT_TRUE(status.ok());
    EXPECT_EQ(attempts, 4);
    BlockAllocRequestMetaPb second, third, fourth, fifth;
    client.BeginBlockRequest(0, 7, &second);
    EXPECT_EQ(second.ack_req_id(), 1);
    client.BeginBlockRequest(0, 7, &third);
    client.ConfirmBlockRequest(0, 7, third.client_req_id());
    client.BeginBlockRequest(0, 7, &fourth);
    EXPECT_EQ(fourth.ack_req_id(), 1);
    client.ConfirmBlockRequest(0, 7, second.client_req_id());
    client.BeginBlockRequest(0, 7, &fifth);
    EXPECT_EQ(fifth.ack_req_id(), 3);
    MallocBlocksPbArg query;
    query.set_query_generation_only(true);
    int calls = 0;
    status = client.RetryBlockAllocRpc(query, reply, [&](bool, auto) {
      ++calls;
      EXPECT_FALSE(query.has_req_meta());
      reply.set_status(kBlockAllocRebuildingStatus);
      return grpc::Status();
    });
    EXPECT_TRUE(status.IsAborted());
    EXPECT_EQ(calls, 1);
  }
};

TEST(BlockAllocatorClientTest, PresetIdentityAndFailoverWatermark) {
  BlockAllocatorGenerationTestPeer::ExerciseRouter();
}

TEST(BlockAllocatorClientTest, SharedProxyAllocatorRpc) {
  BlockAllocatorGenerationTestPeer::ExerciseAllocatorRpc();
}

TEST(BlockAllocatorClientTest, ReclaimsOnlyUnprotectedIsolatedGrants) {
  BlockAllocatorGenerationTestPeer::ExerciseDeadGrantIsolation();
}

TEST(BlockAllocatorClientTest,
     DeadGrantReclaimRecoversFromConcurrentGcWithoutDoubleFree) {
  BlockAllocatorGenerationTestPeer::ExerciseDeadGrantConcurrentGcRace();
}

TEST(BlockAllocatorClientTest, DropsCacheAfterInFlightRefill) {
  using namespace std::chrono_literals;
  std::promise<void> fetch_started;
  std::promise<void> release_fetch;
  auto release = release_fetch.get_future();
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{},
      [&](uint64_t) {
        fetch_started.set_value();
        if (release.wait_for(5s) != std::future_status::ready) {
          throw std::runtime_error("refill test timed out");
        }
        return std::vector<uint64_t>{2, 3};
      },
      1);
  client.TestingSeedBlocks({1});
  auto refill = std::async(std::launch::async,
                           [&] { return client.AllocateBlockSync(0); });
  const auto started = fetch_started.get_future().wait_for(2s);
  if (started != std::future_status::ready) release_fetch.set_value();
  ASSERT_EQ(started, std::future_status::ready);

  std::promise<void> drop_started;
  auto drop = std::async(std::launch::async, [&] {
    drop_started.set_value();
    client.DropLocalFreeBlocks();
  });
  EXPECT_EQ(drop_started.get_future().wait_for(2s), std::future_status::ready);
  EXPECT_EQ(drop.wait_for(50ms), std::future_status::timeout);
  release_fetch.set_value();
  EXPECT_EQ(refill.get(), 1u);
  drop.get();
  EXPECT_EQ(client.TestingCachedBlockCount(), 0u);
}

TEST(BlockAllocatorClientTest, VerifiesAllocatorContinuityBeforeUsingCache) {
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, {});
  BlockAllocatorGenerationTestPeer::InitializeClient(client, 4);
  client.TestingSeedBlocks({7, 8});
  uint64_t server_generation = 4;
  bool query_failed = false;
  client.TestingSetQueryGenerationFn([&](uint64_t slot) {
    EXPECT_EQ(slot, 2u);
    if (query_failed) throw std::runtime_error("injected query failure");
    return server_generation;
  });

  uint64_t verified = 0;
  EXPECT_TRUE(client.VerifyContinuousWithServer(2, &verified));
  EXPECT_EQ(verified, 4u);
  EXPECT_EQ(client.TestingCopyCachedBlocks(), (std::vector<uint64_t>{8, 7}));

  query_failed = true;
  EXPECT_FALSE(client.VerifyContinuousWithServer(2, &verified));
  EXPECT_EQ(client.TestingCachedBlockCount(), 2u);

  query_failed = false;
  ++server_generation;
  EXPECT_FALSE(client.VerifyContinuousWithServer(2, &verified));
  EXPECT_EQ(verified, 4u);
  EXPECT_EQ(client.AllocatorGeneration(), 5u);
  EXPECT_EQ(client.TestingCachedBlockCount(), 0u);
}

TEST(BlockAllocatorGenerationTest, ResetRejectsOldFreeAndUsedReports) {
  BlockAllocatorGenerationTestPeer::ExerciseGeneration();
}

TEST(BlockAllocatorGenerationTest,
     ManagerReturnsOriginalGrantWithoutFreeingRegrant) {
  BlockAllocatorGenerationTestPeer::ExerciseCrossNodeReturn();
}

TEST(BlockAllocatorGenerationTest, CommittedRetirementUsesSeparateAuthority) {
  BlockAllocatorGenerationTestPeer::ExerciseCommittedRetirement();
}

TEST(BlockAllocatorGenerationTest, GcReleaseFencesSequenceAndPoolIncarnation) {
  BlockAllocatorGenerationTestPeer::ExerciseGcRelease();
}

TEST(BlockAllocatorGenerationTest,
     GcReleaseResumesBatchesWithoutFreeingReusedBlocks) {
  BlockAllocatorGenerationTestPeer::ExerciseGcReleaseBatches();
}

TEST(BlockAllocatorClientTest, QueuesSmallReturnsUntilBatchAcknowledgment) {
  BlockAllocatorGenerationTestPeer::ExerciseAsyncReturn();
}

namespace {

using Clock = std::chrono::steady_clock;

std::vector<uint64_t> Seq(uint64_t start, uint64_t count) {
  std::vector<uint64_t> out(count);
  for (uint64_t i = 0; i < count; ++i) {
    out[i] = start + i;
  }
  return out;
}

TEST(BlockAllocatorClientTest, RpcRunsWithoutMutex) {
  std::atomic<LargeBinaryFileAllocatorClient*> ptr{nullptr};
  std::atomic<int> rpc_calls{0};
  auto fetch = [&](uint64_t) {
    auto* c = ptr.load();
    EXPECT_NE(c, nullptr);
    EXPECT_TRUE(c->TestingMutexUnowned());
    rpc_calls.fetch_add(1);
    return Seq(1, kBlockCntEachTimeAllocate);
  };

  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);
  ptr.store(&client);

  const uint64_t got = client.AllocateBlockSync(0);
  EXPECT_EQ(got, 1u);
  EXPECT_EQ(rpc_calls.load(), 1);
  EXPECT_EQ(client.TestingCachedBlockCount(), kBlockCntEachTimeAllocate - 1);
}

TEST(BlockAllocatorClientTest, PrefersConsecutiveRunWithSmallestIds) {
  auto fetch = [](uint64_t) { return Seq(1000, 8); };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 0);
  client.TestingSeedBlocks({12, 11, 10, 3, 2, 1, 20});
  const auto got = client.AllocateGroupBlockSync(0, 3);
  ASSERT_EQ(got.size(), 3u);
  EXPECT_EQ(got[0], 1u);
  EXPECT_EQ(got[1], 2u);
  EXPECT_EQ(got[2], 3u);
  EXPECT_EQ(client.TestingCachedBlockCount(), 4u);
}

TEST(BlockAllocatorClientTest, ConsecutiveRunAcrossHole) {
  auto fetch = [](uint64_t) { return Seq(1000, 8); };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 0);
  client.TestingSeedBlocks({5, 4, 10, 9, 8});
  const auto got = client.AllocateGroupBlockSync(0, 3);
  ASSERT_EQ(got.size(), 3u);
  EXPECT_EQ(got[0], 8u);
  EXPECT_EQ(got[1], 9u);
  EXPECT_EQ(got[2], 10u);
}

TEST(BlockAllocatorClientTest, PrefersConsecutiveRunOf128) {
  auto fetch = [](uint64_t) { return Seq(10000, 8); };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 0);
  client.TestingSeedBlocks(Seq(1, 200));
  const auto got = client.AllocateGroupBlockSync(0, 128);
  ASSERT_EQ(got.size(), 128u);
  for (uint64_t i = 0; i < 128; ++i) {
    EXPECT_EQ(got[i], i + 1);
  }
}

TEST(BlockAllocatorClientTest, ReloadFromZkNullDropsCachedFreeBlocks) {
  auto fetch = [](uint64_t) { return Seq(1000, 8); };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 0);
  client.TestingSeedBlocks({5, 4, 3, 2, 1});
  ASSERT_EQ(client.TestingCachedBlockCount(), 5u);
  client.ReloadFromZk(0, nullptr);
  EXPECT_EQ(client.TestingCachedBlockCount(), 0u);
}

TEST(BlockAllocatorClientTest, SingleFlightOnEmptyCache) {
  std::atomic<LargeBinaryFileAllocatorClient*> ptr{nullptr};
  std::atomic<int> rpc_calls{0};
  auto fetch = [&](uint64_t) {
    EXPECT_TRUE(ptr.load()->TestingMutexUnowned());
    rpc_calls.fetch_add(1);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    return Seq(1, kBlockCntEachTimeAllocate);
  };

  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);
  ptr.store(&client);

  constexpr int kThreads = 16;
  constexpr uint64_t kEach = 10;
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  std::atomic<int> ok{0};
  for (int i = 0; i < kThreads; ++i) {
    threads.emplace_back([&] {
      auto blocks = client.AllocateGroupBlockSync(0, kEach);
      EXPECT_EQ(blocks.size(), kEach);
      ok.fetch_add(1);
    });
  }
  for (auto& t : threads) {
    t.join();
  }
  EXPECT_EQ(ok.load(), kThreads);
  EXPECT_EQ(rpc_calls.load(), 1);
}

TEST(BlockAllocatorClientTest, WatermarkTriggersOnce) {
  std::atomic<int> rpc_calls{0};
  auto fetch = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    return Seq(100000, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);

  client.TestingSeedBlocks(Seq(1, 1025));
  ASSERT_EQ(client.AllocateGroupBlockSync(0, 1).size(), 1u);
  EXPECT_EQ(rpc_calls.load(), 0);
  EXPECT_EQ(client.TestingCachedBlockCount(), 1024);

  ASSERT_EQ(client.AllocateGroupBlockSync(0, 1).size(), 1u);
  EXPECT_EQ(rpc_calls.load(), 1);
  EXPECT_EQ(client.TestingCachedBlockCount(), 1023 + kBlockCntEachTimeAllocate);

  client.TestingSeedBlocks(Seq(1, 2000));
  rpc_calls.store(0);
  ASSERT_EQ(client.AllocateGroupBlockSync(0, 1).size(), 1u);
  EXPECT_EQ(rpc_calls.load(), 0);
}

TEST(BlockAllocatorClientTest, ProgressDuringWatermarkRefill) {
  std::promise<void> unblock;
  std::atomic<int> rpc_calls{0};
  std::atomic<LargeBinaryFileAllocatorClient*> ptr{nullptr};
  auto fetch = [&](uint64_t) {
    EXPECT_TRUE(ptr.load()->TestingMutexUnowned());
    rpc_calls.fetch_add(1);
    unblock.get_future().wait();
    return Seq(100000, kBlockCntEachTimeAllocate);
  };

  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);
  ptr.store(&client);
  client.TestingSeedBlocks(Seq(1, 1124));

  std::thread trigger([&] {
    auto got = client.AllocateGroupBlockSync(0, 200);
    EXPECT_EQ(got.size(), 200u);
  });

  for (int i = 0; i < 1000 && rpc_calls.load() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(rpc_calls.load(), 1);

  const auto t0 = Clock::now();
  for (int i = 0; i < 8; ++i) {
    auto got = client.AllocateGroupBlockSync(0, 1);
    EXPECT_EQ(got.size(), 1u);
  }
  const auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0)
          .count();
  EXPECT_LT(ms, 80);

  unblock.set_value();
  trigger.join();
  EXPECT_EQ(rpc_calls.load(), 1);
}

TEST(BlockAllocatorClientTest, FillsRequestAcrossRefills) {
  std::atomic<int> rpc_calls{0};
  std::atomic<uint64_t> next{1};
  auto fetch = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    const uint64_t start = next.fetch_add(kBlockCntEachTimeAllocate);
    return Seq(start, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);

  auto got = client.AllocateGroupBlockSync(0, 7000);
  EXPECT_EQ(got.size(), 7000u);
  EXPECT_EQ(rpc_calls.load(), 2);
  EXPECT_EQ(client.TestingCachedBlockCount(),
            2 * kBlockCntEachTimeAllocate - 7000);
}

TEST(BlockAllocatorClientTest, EmptyRefillFailsAndUnblocksWaiters) {
  std::atomic<int> rpc_calls{0};
  auto fetch = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    return std::vector<uint64_t>{};
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);

  std::atomic<int> failures{0};
  std::thread waiter([&] {
    try {
      client.AllocateGroupBlockSync(0, 1);
    } catch (const std::runtime_error&) {
      failures.fetch_add(1);
    }
  });
  try {
    client.AllocateGroupBlockSync(0, 1);
  } catch (const std::runtime_error&) {
    failures.fetch_add(1);
  }
  waiter.join();
  EXPECT_EQ(failures.load(), 2);
  EXPECT_GE(rpc_calls.load(), 1);
  EXPECT_EQ(client.TestingCachedBlockCount(), 0u);

  // A later call may retry.
  auto retry = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    return Seq(1, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient retry_client(
      LargeBinaryFileAllocatorClient::ForTest{}, retry);
  EXPECT_EQ(retry_client.AllocateBlockSync(0), 1u);
}

TEST(BlockAllocatorClientTest, MergeAppendsInsteadOfReplace) {
  std::atomic<int> rpc_calls{0};
  auto fetch = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    return Seq(10000, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);

  auto seed = Seq(1, 100);
  client.TestingSeedBlocks(seed);
  auto got = client.AllocateGroupBlockSync(0, 1);
  EXPECT_EQ(got.size(), 1u);
  EXPECT_EQ(rpc_calls.load(), 1);

  const auto cached = client.TestingCopyCachedBlocks();
  EXPECT_EQ(cached.size(), 99 + kBlockCntEachTimeAllocate);
  bool saw_original = false;
  bool saw_new = false;
  for (auto id : cached) {
    if (id >= 1 && id <= 100 && id != got.front()) {
      saw_original = true;
    }
    if (id >= 10000) {
      saw_new = true;
    }
  }
  EXPECT_TRUE(saw_original);
  EXPECT_TRUE(saw_new);
}

TEST(BlockAllocatorClientTest, MergeAcknowledgedBlocksDuringInFlightRefill) {
  std::promise<void> unblock;
  std::atomic<int> rpc_calls{0};
  std::atomic<LargeBinaryFileAllocatorClient*> ptr{nullptr};
  auto fetch = [&](uint64_t) {
    EXPECT_TRUE(ptr.load()->TestingMutexUnowned());
    rpc_calls.fetch_add(1);
    unblock.get_future().wait();
    return Seq(100000, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);
  ptr.store(&client);
  client.TestingSeedBlocks(Seq(1, 1124));

  std::thread trigger([&] {
    auto got = client.AllocateGroupBlockSync(0, 200);
    EXPECT_EQ(got.size(), 200u);
  });

  for (int i = 0; i < 1000 && rpc_calls.load() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(rpc_calls.load(), 1);

  std::vector<uint64_t> returned{999999};
  BlockAllocatorGenerationTestPeer::MergeAcknowledgedBlocks(client, returned);

  unblock.set_value();
  trigger.join();

  bool found = false;
  for (auto id : client.TestingCopyCachedBlocks()) {
    if (id == 999999) {
      found = true;
      break;
    }
  }
  EXPECT_TRUE(found);
}

TEST(BlockAllocatorClientTest, AcknowledgedBlocksWakeEmptyWaiter) {
  std::promise<void> unblock;
  std::atomic<int> rpc_calls{0};
  std::atomic<LargeBinaryFileAllocatorClient*> ptr{nullptr};
  auto fetch = [&](uint64_t) {
    rpc_calls.fetch_add(1);
    unblock.get_future().wait();
    return Seq(100000, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, 1024);
  ptr.store(&client);

  std::thread refiller([&] {
    auto got = client.AllocateGroupBlockSync(0, 1);
    EXPECT_EQ(got.size(), 1u);
  });
  for (int i = 0; i < 1000 && rpc_calls.load() == 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(rpc_calls.load(), 1);

  std::atomic<bool> waiter_done{false};
  std::thread waiter([&] {
    auto got = client.AllocateGroupBlockSync(0, 1);
    EXPECT_EQ(got.size(), 1u);
    EXPECT_EQ(got.front(), 42u);
    waiter_done.store(true);
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  std::vector<uint64_t> returned{42};
  BlockAllocatorGenerationTestPeer::MergeAcknowledgedBlocks(client, returned);

  const auto t0 = Clock::now();
  while (
      !waiter_done.load() &&
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0)
              .count() < 200) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_TRUE(waiter_done.load());
  waiter.join();
  unblock.set_value();
  refiller.join();
}

TEST(BlockAllocatorClientTest, TwoClientsSerializeFetch) {
  std::atomic<int> concurrent{0};
  std::atomic<int> max_concurrent{0};
  std::atomic<uint64_t> next{1};
  auto fetch = [&](uint64_t) {
    const int now = concurrent.fetch_add(1) + 1;
    int prev = max_concurrent.load();
    while (now > prev && !max_concurrent.compare_exchange_weak(prev, now)) {
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    concurrent.fetch_sub(1);
    const uint64_t start = next.fetch_add(kBlockCntEachTimeAllocate);
    return Seq(start, kBlockCntEachTimeAllocate);
  };

  LargeBinaryFileAllocatorClient a(LargeBinaryFileAllocatorClient::ForTest{},
                                   fetch, 1024);
  LargeBinaryFileAllocatorClient b(LargeBinaryFileAllocatorClient::ForTest{},
                                   fetch, 1024);
  std::thread ta([&] { (void)a.AllocateBlockSync(0); });
  std::thread tb([&] { (void)b.AllocateBlockSync(0); });
  ta.join();
  tb.join();
  EXPECT_EQ(max_concurrent.load(), 1);
}

double RunWatermarkBench(uint64_t watermark,
                         std::chrono::microseconds rpc_delay, int threads,
                         uint64_t per_thread) {
  std::atomic<uint64_t> next{1};
  auto fetch = [&](uint64_t) {
    if (rpc_delay.count() > 0) {
      std::this_thread::sleep_for(rpc_delay);
    }
    const uint64_t start = next.fetch_add(kBlockCntEachTimeAllocate);
    return Seq(start, kBlockCntEachTimeAllocate);
  };
  LargeBinaryFileAllocatorClient client(
      LargeBinaryFileAllocatorClient::ForTest{}, fetch, watermark);

  const auto t0 = Clock::now();
  std::vector<std::thread> ts;
  ts.reserve(static_cast<size_t>(threads));
  for (int i = 0; i < threads; ++i) {
    ts.emplace_back([&] {
      for (uint64_t n = 0; n < per_thread; ++n) {
        (void)client.AllocateBlockSync(0);
      }
    });
  }
  for (auto& t : ts) {
    t.join();
  }
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

TEST(BlockAllocatorClientTest, DISABLED_WatermarkSweepBench) {
  constexpr int kThreads = 32;
  constexpr uint64_t kPerThread = 20000;
  const uint64_t watermarks[] = {256, 512, 1024, 2048, 4096};
  const std::chrono::microseconds delays[] = {std::chrono::microseconds(100),
                                              std::chrono::microseconds(1000)};
  for (auto delay : delays) {
    for (auto wm : watermarks) {
      const double ms = RunWatermarkBench(wm, delay, kThreads, kPerThread);
      std::printf("watermark_sweep delay_us=%lld wm=%llu wall_ms=%.2f\n",
                  static_cast<long long>(delay.count()),
                  static_cast<unsigned long long>(wm), ms);
    }
  }
}

TEST(BlockAllocatorClientTest, ClusterNameMustInternIntoCallerOwnedSet) {
  std::set<std::string> intern{"Node3n1"};
  std::vector<LargeBinaryFileManager::Cluster> clusters;
  LargeBinaryFileManager::AddCluster(&(*intern.find("Node3n1")), 100, clusters);
  ASSERT_EQ(clusters.size(), 1u);
  EXPECT_EQ(clusters[0].storage_node_name, &(*intern.find("Node3n1")));
  EXPECT_EQ(*clusters[0].storage_node_name, "Node3n1");
}

}  // namespace
}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
