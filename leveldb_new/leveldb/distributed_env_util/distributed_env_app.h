#pragma once

#include "db/cluster_join.h"

#include "distributed_env_util/zookeeper_client.h"
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace spdk_env {

class DistributedEnvApp {
 public:
  DistributedEnvApp(std::string zk_server_host, int zk_receive_timeout,
                    leveldb::ProcessIdentity compute_identity = {});
  leveldb::ProcessIdentity ComputeIdentity() const { return compute_identity_; }
  const std::string& ComputeHostNqn() const { return compute_hostnqn_; }
  ~DistributedEnvApp();

  void StartNvmf(std::vector<int> nvmf_host_cores,
                 const std::string& spdk_config_json_file, int mem_size_mb = -1,
                 bool json_config_ignore_errors = false);

  std::vector<int> GetNvmfHostCpuCores();

  spdk_env::ZookeeperClient* GetZkClient();

 private:
  // zk_server
  std::string zk_server_host_;
  int zk_receive_timeout_;
  const leveldb::ProcessIdentity compute_identity_;
  const std::string compute_hostnqn_;
  spdk_env::ZookeeperClient zk_client_;

  // nvmf_host_cores
  std::vector<int> nvmf_host_core_list_;
  std::unique_ptr<std::thread> nvmf_app_first_thread_;
  int meta_core_ = -1;
};

}  // namespace spdk_env