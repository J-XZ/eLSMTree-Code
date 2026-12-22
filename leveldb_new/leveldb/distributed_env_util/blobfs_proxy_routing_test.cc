#include "distributed_env_util/blobfs_proxy_routing.h"

#include <algorithm>
#include <future>
#include <limits>
#include <set>

#include "gtest/gtest.h"

namespace spdk_env {
namespace {

TEST(BlobfsProxyRouting, ProfileOrderAndMinimalMovement) {
  const std::vector<uint32_t> order{7, 2, 5};
  std::vector<ProxyMember> members{
      {2, "a", "2-a"}, {5, "b", "5-b"}, {7, "c", "7-c"}};
  auto full = ComputePartitionRoutes(60, order, members);
  ASSERT_EQ(full.size(), 60u);
  for (size_t p = 0; p < full.size(); ++p) EXPECT_EQ(full[p], order[p % 3]);
  members.erase(members.begin());
  const auto reduced = ComputePartitionRoutes(60, order, members);
  std::reverse(members.begin(), members.end());
  members.push_back(members.front());
  EXPECT_EQ(reduced, ComputePartitionRoutes(60, order, members));
  for (size_t p = 0; p < reduced.size(); ++p) {
    if (full[p] != 2) EXPECT_EQ(reduced[p], full[p]);
    EXPECT_TRUE(reduced[p] == 5 || reduced[p] == 7);
  }
  EXPECT_EQ(ComputePartitionRoutes(60, order, {members.front()}),
            std::vector<uint32_t>(60, members.front().node_id));
  EXPECT_TRUE(ComputePartitionRoutes(60, order, {}).empty());
  EXPECT_TRUE(ComputePartitionRoutes(60, {}, members).empty());
  EXPECT_TRUE(ComputePartitionRoutes(0, order, members).empty());
}

TEST(BlobfsProxyRouting, CanonicalNamesAndControlPartition) {
  for (const auto* name : {"MANIFEST-000001", "/tmp/db/MANIFEST-000123"}) {
    EXPECT_EQ(InitialPartitionForFile(name, 11), 0u);
  }
  std::set<uint32_t> targets;
  for (int i = 0; i < 200; ++i) {
    auto name = std::to_string(i) + ".ldb";
    const auto partition = InitialPartitionForFile(name, 11);
    EXPECT_EQ(InitialPartitionForFile("/tmp/db/" + name, 11), partition);
    targets.insert(partition);
  }
  EXPECT_EQ(targets.size(), 11u);
}

TEST(BlobfsProxyRouting, ReplicaFileZnodeUsesCanonicalBasename) {
  constexpr uint32_t partitions = 11;
  const std::string final = "000123.ldb";
  const auto partition = InitialPartitionForFile(final, partitions);
  const auto root = "/b2/p" + std::to_string(partition);
  EXPECT_EQ(BlobfsPartitionRootZkPath(2, partition), root);
  EXPECT_EQ(BlobfsFileZkPath(2, "/db/" + final, partitions),
            root + "/" + final);
}

TEST(BlobfsProxyRouting, HashesOrdinaryNamesInFull) {
  constexpr uint32_t partitions = 65521;
  for (const auto* name : {"000123.ldb", "000123.log", "000123.ldb.a5-1.tmp"}) {
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char ch : std::string_view(name)) {
      hash ^= ch;
      hash *= 1099511628211ULL;
    }
    EXPECT_EQ(InitialPartitionForFile(name, partitions), hash % partitions)
        << name;
  }
}

TEST(BlobfsProxyRouting, MemberIdentityAndProfileMapping) {
  const auto name = FormatProxyMemberName(7, "12-42");
  ProxyMember member;
  ASSERT_TRUE(ParseProxyMemberName(name, &member));
  EXPECT_EQ(member.node_id, 7u);
  EXPECT_EQ(member.instance_id, "12-42");
  EXPECT_EQ(BuildProxyHostNqn(member), "nqn.2016-06.io.spdk:proxy-7-12-42");
  for (const auto* entry :
       {"", "7", "7-", "-abc", "+7-a", "x-a", "4294967296-a", "7-a/b"}) {
    EXPECT_FALSE(ParseProxyMemberName(entry, &member));
  }
  const auto ips =
      BuildProxyIpMap({7, 2, 5}, {"10.0.0.8", "10.0.0.3", "10.0.0.6"});
  EXPECT_EQ(ips.at(7), "10.0.0.8");
  const auto members = ParseProxyMembers({"7-b", "7-a", "9-a", "bad"}, ips);
  ASSERT_EQ(members.size(), 1u);
  EXPECT_EQ(members.front().entry_name, "7-a");
}

TEST(BlobfsProxyRouting, ComputeNqnAndFenceUsePhysicalNodeAndBoot) {
  const auto boot = std::numeric_limits<uint64_t>::max();
  const auto host = BuildComputeHostNqn(7, boot);
  EXPECT_EQ(host,
            "nqn.2026-01.org.elsmtree:compute-node7-18446744073709551615");
  EXPECT_TRUE(IsStorageDrainHostNqn(host));
  EXPECT_NE(host, BuildProxyHostNqn({7, std::to_string(boot), {}}));
  EXPECT_NE(host, BuildComputeHostNqn(7, boot - 1));
  const auto path = ComputeFenceZkPath(7, boot);
  EXPECT_EQ(path, "/elsm_compute_fence/cn_7_18446744073709551615");
  uint32_t node;
  uint64_t decoded_boot;
  ASSERT_TRUE(ParseComputeFenceZkPath(path, &node, &decoded_boot));
  EXPECT_EQ(node, 7u);
  EXPECT_EQ(decoded_boot, boot);
  EXPECT_FALSE(
      ParseComputeFenceZkPath(ComputeFenceZkPath(7, 0), &node, &decoded_boot));
  EXPECT_FALSE(ParseComputeFenceZkPath("/elsm_compute_fence/cn_07_1", &node,
                                       &decoded_boot));
}

TEST(BlobfsProxyRouting, ComputeJsonKeepsDataPortAndOtherControllers) {
  const auto input =
      R"({/* config */"subsystems":[{"subsystem":"bdev","config":[
    {"method":"bdev_nvme_attach_controller","params":{"name":"a","trtype":"RDMA","trsvcid":"4420"}},
    {"method":"bdev_nvme_attach_controller","params":{"name":"b","trtype":"rdma","trsvcid":"4420","hostnqn":"stale\u002dname"}},
    {"method":"bdev_nvme_attach_controller","params":{"name":"c","trtype":"PCIe","hostnqn":"local","limit":18446744073709551615}}
  ]}]})";
  const auto host = BuildComputeHostNqn(7, 1);
  const auto rewritten = RewriteSpdkJsonWithHostNqn(input, host);
  EXPECT_NE(rewritten.find(host), rewritten.rfind(host));
  EXPECT_NE(rewritten.find("4420"), rewritten.rfind("4420"));
  EXPECT_EQ(rewritten.find("4421"), std::string::npos);
  EXPECT_EQ(rewritten.find("stale"), std::string::npos);
  EXPECT_NE(rewritten.find("local"), std::string::npos);
  EXPECT_NE(rewritten.find("18446744073709551615"), std::string::npos);
  EXPECT_NE(rewritten.find("/* config */"), std::string::npos);
}

TEST(BlobfsProxyRouting, ComputeFenceIncludesExplicitMain) {
  const auto peers = BuildProxyIpMap({3, 7}, {"10.10.1.4", "10.10.1.8"});
  uint32_t node;
  uint64_t boot;
  std::string ip;
  ASSERT_TRUE(ParseComputeRetireRequest("7 41 10.10.1.8", &node, &boot, &ip));
  const auto* main = ComputeFencePeer(peers, node, boot);
  ASSERT_NE(main, nullptr);
  EXPECT_EQ(*main, ip);
  EXPECT_EQ(ComputeFencePeer(peers, node, 0), nullptr);
  EXPECT_EQ(ComputeFencePeer(peers, 1, boot), nullptr);
  EXPECT_NE(ComputeFenceZkPath(node, boot), ComputeFenceZkPath(node, boot + 1));
}

TEST(BlobfsProxyRouting, ComputeRetireRejectsInvalidIdentityAndEndpoints) {
  uint32_t node;
  uint64_t boot;
  std::string ip;
  EXPECT_TRUE(ParseComputeRetireRequest("15 22 10.10.1.16", &node, &boot, &ip));
  EXPECT_EQ(node, 15u);
  EXPECT_EQ(boot, 22u);
  EXPECT_EQ(ip, "10.10.1.16");
  for (const auto* bad :
       {"256 22 10.10.1.16", "15 0 10.10.1.16", "15 22 8.8.8.8",
        "15 +22 10.10.1.16", "15 22 10.10.1.16 extra"}) {
    EXPECT_FALSE(ParseComputeRetireRequest(bad, &node, &boot, &ip)) << bad;
  }
}

TEST(BlobfsProxyRouting,
     LastMountRecordRequiresMatchingIdentityAndSlotGenerations) {
  const LastMountRecord record{"7-12-42",
                               "nqn.2016-06.io.spdk:proxy-7-12-42",
                               {0, 3, std::numeric_limits<uint64_t>::max()}};
  LastMountRecord decoded;
  ASSERT_TRUE(ParseLastMountRecord(FormatLastMountRecord(record), &decoded));
  EXPECT_EQ(decoded.member_name, record.member_name);
  EXPECT_EQ(decoded.hostnqn, record.hostnqn);
  EXPECT_EQ(decoded.slot_gens, record.slot_gens);
  for (const auto* malformed :
       {"", "7-a  0", "7-a nqn.2016-06.io.spdk:proxy-8-a 0",
        "7-a nqn.2016-06.io.spdk:proxy-7-a -1",
        "7-a nqn.2016-06.io.spdk:proxy-7-a 0,",
        "7-a nqn.2016-06.io.spdk:proxy-7-a 18446744073709551616"}) {
    EXPECT_FALSE(ParseLastMountRecord(malformed, &decoded));
  }
}

TEST(BlobfsProxyRouting,
     SlotReplacementRecordRoundTripsAndRejectsMalformedFields) {
  SlotReplaceRecord record{2,
                           17,
                           "rebuilding",
                           {{"Node3n1", "10.10.1.4", "10.10.1.7",
                             "nqn.2016-06.io.spdk:cnode3", "4420"},
                            {"Node4n1", "10.10.1.5", "10.10.1.8",
                             "nqn.2016-06.io.spdk:cnode4", "4421"}}};
  for (const auto* state : {"rebuilding", "ready"}) {
    record.state = state;
    const auto encoded = FormatSlotReplaceRecord(record);
    SlotReplaceRecord parsed;
    ASSERT_TRUE(ParseSlotReplaceRecord(encoded, &parsed));
    EXPECT_EQ(parsed.slot, record.slot);
    EXPECT_EQ(parsed.generation, record.generation);
    EXPECT_EQ(parsed.state, state);
    EXPECT_EQ(parsed.members, record.members);
  }
  for (auto field : {&SlotMemberReplace::bdev_name, &SlotMemberReplace::old_ip,
                     &SlotMemberReplace::new_ip, &SlotMemberReplace::nqn}) {
    auto duplicate = record;
    duplicate.members[1].*field = duplicate.members[0].*field;
    SlotReplaceRecord parsed;
    EXPECT_FALSE(
        ParseSlotReplaceRecord(FormatSlotReplaceRecord(duplicate), &parsed));
  }
  for (const auto* bad :
       {"2 0 ready bdev|old|new|nqn|4420", "2 -1 ready bdev|old|new|nqn|4420",
        "2 18446744073709551616 ready bdev|old|new|nqn|4420",
        "slot 1 ready bdev|old|new|nqn|4420", "2 1 done bdev|old|new|nqn|4420",
        "2 1 ready ", "2 1 ready bdev||new|nqn|4420",
        "2 1 ready bdev|old|new|nqn", "2 1 ready bdev|old|new|nqn|4420|tail",
        "2 1 ready bdev|old|new|nqn|4420,", "2 1 ready bdev|old|new|nqn|44 20",
        "2 1 ready bdev|old|new|nqn|4420\n", "2 1 ready new old nqn 4420"}) {
    SlotReplaceRecord parsed;
    EXPECT_FALSE(ParseSlotReplaceRecord(bad, &parsed)) << bad;
  }
}

TEST(BlobfsProxyRouting, RetryingSameReplacementKeepsItsGeneration) {
  const SlotReplaceRecord rebuilding{0,
                                     3,
                                     "rebuilding",
                                     {{"a", "old1", "new1", "nqn1", "4420"},
                                      {"b", "old2", "new2", "nqn2", "4420"}}};
  auto conflicting = rebuilding.members;
  conflicting[1].new_ip = "different";
  EXPECT_EQ(SelectSlotReplacementGeneration({}, rebuilding.members), 1u);
  EXPECT_EQ(SelectSlotReplacementGeneration(rebuilding, rebuilding.members),
            3u);
  EXPECT_FALSE(SelectSlotReplacementGeneration(rebuilding, conflicting));
  auto ready = rebuilding;
  ready.state = "ready";
  EXPECT_EQ(SelectSlotReplacementGeneration(ready, ready.members), 3u);
  EXPECT_EQ(SelectSlotReplacementGeneration(ready, conflicting), 4u);
}

TEST(BlobfsProxyRouting, ReplacementGenerationSurvivesPartitionTakeover) {
  SlotReplaceRecord record{
      0, 3, "rebuilding", {{"bdev", "old", "new", "nqn", "4420"}}};

  EXPECT_TRUE(PoolReadyMatchesGeneration("0", 0));
  EXPECT_FALSE(PoolReadyMatchesGeneration("", 0));
  EXPECT_FALSE(PoolReadyMatchesGeneration("03", 3));
  EXPECT_FALSE(SlotPartitionNeedsRebuild(record, "3"));
  EXPECT_TRUE(SlotPartitionNeedsRebuild(record, "2"));
  EXPECT_TRUE(SlotPartitionNeedsRebuild(record, ""));
  record.state = "ready";
  EXPECT_FALSE(SlotPartitionNeedsRebuild(record, "2"));
}

TEST(BlobfsProxyRouting, FailCtrlrUsesStorageMappingInsteadOfIpOctet) {
  const auto local = CollectLocalStorageCtrlrNames(
      {{"Node9n1", "10.10.1.8"}, {"Node8n1", "10.10.1.12"}}, "10.10.1.8");
  EXPECT_EQ(local, std::vector<std::string>{"Node9"});
  EXPECT_TRUE(IsAllowedRemoteFailCtrlrName("Node8", local));
  EXPECT_FALSE(IsAllowedRemoteFailCtrlrName("Node9", local));
  EXPECT_FALSE(IsAllowedRemoteFailCtrlrName("Node9n1", local));
  EXPECT_FALSE(IsAllowedRemoteFailCtrlrName("", local));
  EXPECT_FALSE(IsAllowedRemoteFailCtrlrName(std::string(65, 'a'), local));
  EXPECT_FALSE(IsAllowedRemoteFailCtrlrName("Node/8", local));
}

TEST(BlobfsProxyRouting,
     DrainRequestsShareInFlightCompletionEvenAfterWaiterTimesOut) {
  using namespace std::chrono_literals;
  using Clock = std::chrono::steady_clock;
  StorageDrainRequests requests;
  const StorageDrainRequests::Key key{"proxy-7", "10.10.1.4"};
  const auto [first, launch] = requests.Join(key);
  ASSERT_TRUE(launch);
  const auto timeout = first->WaitUntil(Clock::now());
  EXPECT_EQ(timeout.status, StorageDrainStatus::kError);
  EXPECT_EQ(timeout.error, "timeout");
  const auto [second, duplicate_launch] = requests.Join(key);
  EXPECT_FALSE(duplicate_launch);
  EXPECT_EQ(first, second);

  const StorageDrainRequests::Key other_key{"proxy-7", "10.10.1.5"};
  const auto [other, other_launch] = requests.Join(other_key);
  EXPECT_TRUE(other_launch);

  auto waiter = std::async(std::launch::async, [request = second] {
    return request->WaitUntil(Clock::now() + 2s);
  });
  requests.Complete(key, {StorageDrainStatus::kOk, 42, {}});
  const auto result = waiter.get();
  EXPECT_EQ(result.status, StorageDrainStatus::kOk);
  EXPECT_EQ(result.target_gen, 42u);
  EXPECT_EQ(first->WaitUntil(Clock::now()).target_gen, 42u);
  EXPECT_EQ(other->WaitUntil(Clock::now()).status, StorageDrainStatus::kError);

  const auto [next, new_launch] = requests.Join(key);
  EXPECT_TRUE(new_launch);
  EXPECT_NE(first, next);
  requests.Complete(key, {StorageDrainStatus::kError, 0, "rejected"});
  EXPECT_EQ(next->WaitUntil(Clock::now()).error, "rejected");
  requests.Complete(other_key, {StorageDrainStatus::kOk, 43, {}});
}

}  // namespace
}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
