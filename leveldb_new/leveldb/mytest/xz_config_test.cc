#include "gtest/gtest.h"
#include "leveldb/env.h"
#include "mytest/my_config.h"
#include "distributed_env_util/xz_wait_simple_rpc.h"

#include <chrono>
#include <cstdio>
#include <fstream>
#include <initializer_list>
#include <memory>
#include <string>

namespace {

std::string WriteTempKeyFile() {
  const std::string path = "/tmp/xz_config_test_keys.txt";
  std::ofstream out(path);
  out << "a\nb\nc\n";
  return path;
}

void ApplyRequiredExcept(my_config::XzConfig& cfg, bool names, bool ip_map,
                         bool key_file, bool partition_count = true) {
  cfg.Apply("kCopyCnt", "2");
  cfg.Apply("kClientCnt", "2");
  cfg.Apply("kComputeNodeIds", "7,2,5");
  cfg.Apply("kComputeNodeIpList", "10.10.1.8,10.10.1.3,10.10.1.6");
  cfg.Apply("kMainNodeIp", "10.10.1.1");
  cfg.Apply("kZookeeperServerHost", "10.10.1.1:2181");
  cfg.Apply("kDbPath", "/tmp/testDB");
  cfg.Apply("kClusterIpPrefix", "10.10.1.");
  cfg.Apply("kIbDeviceNameList", "rocep195s0");
  cfg.Apply("kNumaSocket", "0");
  cfg.Apply("kReplicationBatchSize", "2500");
  cfg.Apply("kLargeBinaryFileSizeThreshold", "0.8");
  if (partition_count) {
    cfg.Apply("kBlobfsPartitionCount", "3");
  }
  if (names) {
    cfg.Apply("kStorageNodeNamesForEachCopy", "Node3n1;Node4n1;Node5n1");
  }
  if (ip_map) {
    cfg.Apply("kStorageNodeIpMap",
              "Node3n1:10.10.1.4,Node4n1:10.10.1.5,Node5n1:10.10.1.6");
  }
  if (key_file) {
    cfg.Apply("kKeySpaceExampleFile", WriteTempKeyFile());
  }
}

TEST(XzConfig, ComputeDbEndpoint) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  EXPECT_EQ(cfg.GetDbRpcServerIp(), "10.10.1.1");
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzConfig, ParseThreeGroups) {
  my_config::XzConfig cfg;
  cfg.Apply("kStorageNodeNamesForEachCopy", "Node3n1;Node4n1;Node5n1");
  const auto& groups = cfg.GetStorageNodeNamesForEachCopy();
  ASSERT_EQ(groups.size(), 3U);
  ASSERT_EQ(groups[0].size(), 1U);
  ASSERT_EQ(groups[1].size(), 1U);
  ASSERT_EQ(groups[2].size(), 1U);
  EXPECT_EQ(groups[0][0], "Node3n1");
  EXPECT_EQ(groups[1][0], "Node4n1");
  EXPECT_EQ(groups[2][0], "Node5n1");
}

TEST(XzConfig, MissingMapEntryDies) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, true, false, true);
        cfg.Apply("kStorageNodeIpMap", "Node3n1:10.10.1.4,Node4n1:10.10.1.5");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kStorageNodeIpMap");
}

TEST(XzConfig, GroupCountMustEqualCopyCntPlusOne) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, false, true, true);
        cfg.Apply("kStorageNodeNamesForEachCopy", "Node3n1;Node4n1");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kStorageNodeNamesForEachCopy");
}

TEST(XzConfig, PrefixOctetUsesPrefixSizeNot8) {
  const std::string prefix = "10.10.10.";
  EXPECT_EQ(prefix.size(), 9U);
  EXPECT_EQ(my_config::LastOctetAfterPrefix("10.10.10.7", prefix), 7);
  EXPECT_EQ(my_config::LastOctetAfterPrefix("10.10.10.12", prefix), 12);

  my_config::XzConfig cfg;
  cfg.Apply("kClusterIpPrefix", "10.10.10.");
  EXPECT_EQ(
      my_config::LastOctetAfterPrefix("10.10.10.4", cfg.GetClusterIpPrefix()),
      4);

  // Hardcoding 8 would cut "10.10.10" and leave ".7", which is not 7.
  EXPECT_NE(my_config::LastOctetAfterPrefix("10.10.10.7", prefix),
            my_config::LastOctetAfterPrefix("10.10.10.7", "10.10.10"));
}

TEST(XzConfig, ZeroClientCntValidates) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.Apply("kClientCnt", "0");
  cfg.Apply("kComputeNodeIds", "7");
  cfg.Apply("kComputeNodeIpList", "10.10.1.8");
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzConfig, ThreeBlobfsProxiesWithFewerDbNodes) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  for (const char* client_cnt : {"0", "1"}) {
    SCOPED_TRACE(client_cnt);
    cfg.Apply("kClientCnt", client_cnt);
    cfg.ValidateOrDie(my_config::Role::kCompute);
    EXPECT_EQ(cfg.GetComputeNodeIds(), (std::vector<uint32_t>{7, 2, 5}));
    EXPECT_EQ(cfg.GetBlobfsPartitionCount(), 3);
    EXPECT_EQ(cfg.GetProxyNodeIds(), cfg.GetComputeNodeIds());
  }
}

TEST(XzConfig, ColdStandbyDoesNotJoinProxyRing) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.Apply("kComputeNodeIds", "7,2,5,9");
  cfg.Apply("kComputeNodeIpList", "10.10.1.8,10.10.1.3,10.10.1.6,10.10.1.10");
  cfg.Apply("kBlobfsProxyCount", "3");
  cfg.Apply("kMainNodeIp", "10.10.1.10");
  cfg.ValidateOrDie(my_config::Role::kCompute);
  EXPECT_EQ(cfg.GetProxyNodeIds(), (std::vector<uint32_t>{7, 2, 5}));
  EXPECT_EQ(cfg.GetComputeNodeIds().back(), 9u);
  EXPECT_EQ(cfg.GetMainNodeIp(), cfg.GetComputeNodeIpList().back());
}

TEST(XzConfig, ComputeProfileRouting) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  EXPECT_EQ(cfg.GetComputeNodeIds(), (std::vector<uint32_t>{7, 2, 5}));
  EXPECT_EQ(cfg.GetComputeNodeIpList().front(), "10.10.1.8");
  EXPECT_EQ(cfg.GetBlobfsProxyNodeId(), -1);
  cfg.Apply("kBlobfsProxyNodeId", "7");
  EXPECT_EQ(cfg.GetBlobfsProxyNodeId(), 7);
  EXPECT_DEATH(
      {
        cfg.Apply("kComputeNodeIds", "7,2");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kComputeNodeIds");
  EXPECT_DEATH(
      {
        cfg.Apply("kComputeNodeIds", "7,2,2");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "duplicate node ID");
  EXPECT_DEATH(
      {
        cfg.Apply("kComputeNodeIpList", "10.10.1.8");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kComputeNodeIpList");
  EXPECT_DEATH(cfg.Apply("kComputeNodeIpList", "10.10.1.8,,10.10.1.6"),
               "empty list entry");
}

TEST(XzConfig, ZeroWhichCopyValidates) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.Apply("kWhichCopy", "0");
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzWaitSimpleRpc, SendMessageUntilTimesOutWhenNobodyListens) {
  xz_wait_simple_rpc::Client client("127.0.0.1", 59999);
  const auto deadline =
      std::chrono::system_clock::now() + std::chrono::milliseconds(300);
  EXPECT_FALSE(client.SendMessageUntil("run", deadline));
}

TEST(XzConfig, ReplaceStorageNodeIpsPublishesACompleteSnapshot) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  const auto& original = cfg.GetStorageNodeIpMap();
  cfg.ReplaceStorageNodeIps(
      {{"Node3n1", "10.10.1.7"}, {"Node4n1", "10.10.1.8"}});
  const auto& ip_map = cfg.GetStorageNodeIpMap();
  EXPECT_EQ(ip_map.at("Node3n1"), "10.10.1.7");
  EXPECT_EQ(ip_map.at("Node4n1"), "10.10.1.8");
  EXPECT_EQ(ip_map.at("Node5n1"), "10.10.1.6");
  cfg.ReplaceStorageNodeIps({{"Node3n1", "10.10.1.9"}});
  EXPECT_EQ(original.at("Node3n1"), "10.10.1.4");
  EXPECT_EQ(original.at("Node4n1"), "10.10.1.5");
  EXPECT_EQ(ip_map.at("Node3n1"), "10.10.1.7");
  EXPECT_EQ(ip_map.at("Node4n1"), "10.10.1.8");
  EXPECT_EQ(cfg.GetStorageNodeIpMap().at("Node3n1"), "10.10.1.9");
}

TEST(XzConfig, LocalBdevNameFollowsIpMapNotHostOctet) {
  std::map<std::string, std::string> ip_map{
      {"Node3n1", "10.10.1.7"},
      {"Node4n1", "10.10.1.5"},
      {"Node5n1", "10.10.1.6"},
  };
  EXPECT_EQ(my_config::LocalBdevNameForIp(ip_map, "10.10.1.7", 7), "Node3n1");
  EXPECT_EQ(my_config::LocalBdevNameForIp(ip_map, "10.10.1.5", 5), "Node4n1");
  EXPECT_EQ(my_config::LocalBdevNameForIp(ip_map, "10.10.1.99", 7), "Node6n1");
}

TEST(XzConfig, EqualAdjacentKeysDoNotFailValidate) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzConfig, MissingKeySpaceFileDies) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, true, true, false);
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kKeySpaceExampleFile");
}

TEST(XzConfig, MissingPrefixDiesOnValidate) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        cfg.ValidateOrDie(my_config::Role::kNvmfTarget);
      },
      "kClusterIpPrefix");
}

TEST(XzConfig, PortKeysAreNotConfigurable) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        cfg.Apply("kBlobfsProxyPort", "1");
      },
      "not configurable");
}

TEST(XzConfig, ComputeValidateDoesNotRequireBlobfsProxyIp) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzConfig, MissingBlobfsProxyIpDies) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        (void)cfg.GetBlobfsProxyIp();
      },
      "kBlobfsProxyIp");
}

TEST(XzConfig, UnsetConfigPathDies) {
  EXPECT_DEATH(
      {
        my_config::RequireReadableFilePathOrDie("kConfigJsonPath",
                                                my_config::kUnsetFilePath);
      },
      "kConfigJsonPath");
}

TEST(XzConfig, MissingJsonFileDies) {
  EXPECT_DEATH(
      {
        my_config::RequireReadableFilePathOrDie(
            "kConfigJsonPath", "/tmp/xz_config_test_missing.json");
      },
      "kConfigJsonPath");
}

TEST(XzConfig, BlobfsPartitionCountDefaultsToUnset) {
  my_config::XzConfig cfg;
  EXPECT_EQ(cfg.GetBlobfsPartitionCount(), -1);
  EXPECT_FALSE(cfg.GetBlobfsLayoutPublish());
}

TEST(XzConfig, BlobfsPartitionCountParses) {
  my_config::XzConfig cfg;
  cfg.Apply("kBlobfsPartitionCount", "3");
  EXPECT_EQ(cfg.GetBlobfsPartitionCount(), 3);
}

struct ConfigEdit {
  const char* key;
  const char* value;
};

void ExpectApplyDeath(const ConfigEdit& edit) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        cfg.Apply(edit.key, edit.value);
      },
      edit.key);
}

void ExpectComputeValidationDeath(std::initializer_list<ConfigEdit> edits,
                                  const char* error) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, true, true, true);
        for (const auto& edit : edits) {
          cfg.Apply(edit.key, edit.value);
        }
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      error);
}

TEST(XzConfig, BlobfsPartitionCountRejectsInvalidValues) {
  for (const char* value : {"0", "-1", "3.0"}) {
    ExpectApplyDeath({"kBlobfsPartitionCount", value});
  }
}

TEST(XzConfig, ComputeRequiresBlobfsPartitionCount) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, true, true, true, false);
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kBlobfsPartitionCount");
}

TEST(XzConfig, BlobfsPartitionCountMustCoverAllComputeNodes) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        ApplyRequiredExcept(cfg, true, true, true);
        cfg.Apply("kBlobfsPartitionCount", "2");
        cfg.ValidateOrDie(my_config::Role::kCompute);
      },
      "kBlobfsPartitionCount");
}

TEST(XzConfig, BlobfsLayoutPublishWithPartitionCountValidates) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.Apply("kBlobfsLayoutPublish", "1");
  EXPECT_TRUE(cfg.GetBlobfsLayoutPublish());
  cfg.ValidateOrDie(my_config::Role::kCompute);
}

TEST(XzConfig, BlobfsLayoutPublishRejectsNonBoolean) {
  EXPECT_DEATH(
      {
        my_config::XzConfig cfg;
        cfg.Apply("kBlobfsLayoutPublish", "2");
      },
      "kBlobfsLayoutPublish");
}

TEST(XzConfig, ParseReplicaTopologyAndResourceBudgets) {
  my_config::XzConfig cfg;
  ApplyRequiredExcept(cfg, true, true, true);
  cfg.Apply("kReplicaExecutorNodeIds", "0,1,7");
  cfg.Apply("kReplicaSlotOwnerNodeIds", "1,7");
  cfg.Apply("kOwnedReplicaSlots", "1,2");
  cfg.Apply("kDbRpcServerThreadCnt", "12");
  cfg.Apply("kForegroundSpdkIoCores", "4,6");
  cfg.Apply("kReplicaSpdkIoCores", "8,10");
  cfg.Apply("kReplicaCopyMaxInflight", "20");
  cfg.Apply("kReplicaMemMaxInflightRpcs", "300");
  cfg.Apply("kReplicaMemMaxInflightBytes", "67108864");
  cfg.ValidateOrDie(my_config::Role::kCompute);

  EXPECT_EQ(cfg.GetReplicaExecutorNodeIds(), (std::vector<int>{0, 1, 7}));
  EXPECT_EQ(cfg.GetReplicaSlotOwnerNodeIds(), (std::vector<int>{1, 7}));
  EXPECT_EQ(cfg.GetOwnedReplicaSlots(), (std::vector<int>{1, 2}));
  EXPECT_EQ(cfg.GetDbRpcServerThreadCnt(), 12);
  EXPECT_EQ(cfg.GetForegroundSpdkIoCores(), (std::vector<int>{4, 6}));
  EXPECT_EQ(cfg.GetReplicaSpdkIoCores(), (std::vector<int>{8, 10}));
  EXPECT_EQ(cfg.GetReplicaCopyMaxInflight(), 20);
  EXPECT_EQ(cfg.GetReplicaMemMaxInflightRpcs(), 300);
  EXPECT_EQ(cfg.GetReplicaMemMaxInflightBytes(), 67108864U);
}

TEST(XzConfig, ReplicaTopologyRejectsDuplicateAndInvalidIds) {
  const ConfigEdit cases[] = {
      {"kOwnedReplicaSlots", "1,1"},
      {"kOwnedReplicaSlots", "3"},
      {"kReplicaExecutorNodeIds", "0,1,1"},
      {"kReplicaExecutorNodeIds", "0,-1"},
  };
  for (const auto& edit : cases) {
    ExpectComputeValidationDeath({edit}, edit.key);
  }
}

TEST(XzConfig, ReplicaSlotOwnerCountAndMembershipAreValidated) {
  const std::initializer_list<ConfigEdit> cases[] = {
      {{"kReplicaSlotOwnerNodeIds", "1"}},
      {{"kReplicaExecutorNodeIds", "0,1"}, {"kReplicaSlotOwnerNodeIds", "1,2"}},
  };
  for (const auto& edits : cases) {
    ExpectComputeValidationDeath(edits, "kReplicaSlotOwnerNodeIds");
  }
}

TEST(XzConfig, ResourceBudgetsMustBePositive) {
  const ConfigEdit cases[] = {
      {"kDbRpcServerThreadCnt", "0"},
      {"kReplicaCopyMaxInflight", "-1"},
      {"kReplicaMemMaxInflightRpcs", "0"},
      {"kReplicaMemMaxInflightBytes", "-1"},
  };
  for (const auto& edit : cases) {
    ExpectApplyDeath(edit);
  }
}

TEST(XzConfig, SpdkCoreListsRejectDuplicates) {
  const ConfigEdit cases[] = {
      {"kForegroundSpdkIoCores", "4,4"},
      {"kReplicaSpdkIoCores", "5,5"},
  };
  for (const auto& edit : cases) {
    ExpectComputeValidationDeath({edit}, edit.key);
  }
}

TEST(Env, SlotBoundFallbackKeepsSlotsIndependent) {
  leveldb::Env* base = leveldb::Env::Posix();
  const int base_slot = base->GetWhichCopy();
  std::unique_ptr<leveldb::Env> slot_one(
      leveldb::Env::NewSlotBoundEnv(base, 1));
  std::unique_ptr<leveldb::Env> slot_two(
      leveldb::Env::NewSlotBoundEnv(base, 2));

  EXPECT_EQ(slot_one->GetWhichCopy(), 1);
  EXPECT_EQ(slot_two->GetWhichCopy(), 2);
  EXPECT_EQ(base->GetWhichCopy(), base_slot);
  slot_one->SetWhichCopy(1);
  slot_two->SetWhichCopy(2);
  EXPECT_EQ(base->GetWhichCopy(), base_slot);
}

}  // namespace

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  const int result = RUN_ALL_TESTS();
  std::remove("/tmp/xz_config_test_keys.txt");
  return result;
}

TEST(XzConfig, ReshardParameters) {
  my_config::XzConfig cfg;
  EXPECT_EQ(cfg.GetReshardWindowNodeCnt(), 3);
  EXPECT_EQ(cfg.GetReshardImbalanceRatio(), 1.5);
  cfg.Apply("kReshardWindowNodeCnt", "2");
  cfg.Apply("kReshardImbalanceRatio", "2.25");
  EXPECT_EQ(cfg.GetReshardWindowNodeCnt(), 2);
  EXPECT_EQ(cfg.GetReshardImbalanceRatio(), 2.25);
  ExpectApplyDeath({"kReshardWindowNodeCnt", "0"});
  ExpectApplyDeath({"kReshardImbalanceRatio", "1"});
  ExpectApplyDeath({"kReshardImbalanceRatio", "nan"});
}
