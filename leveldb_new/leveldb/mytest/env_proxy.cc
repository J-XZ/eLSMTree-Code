#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_server.h"
#include "mytest/my_config.h"
#include "thread_safe_printx.h"

#include <arpa/inet.h>
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>
#include <pthread.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <strings.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <string>
#include <thread>
#include <vector>

namespace {
inline std::string Trim(const std::string& str) {
  auto front = std::find_if_not(str.begin(), str.end(),
                                [](int c) { return std::isspace(c); });
  return {front, std::find_if_not(str.rbegin(),
                                  std::string::const_reverse_iterator(front),
                                  [](int c) { return std::isspace(c); })
                     .base()};
}

std::string WriteProxyConfig(const std::string& source, int node_id,
                             const std::string& hostnqn) {
  google::protobuf::Struct config;
  std::ifstream input(source);
  const std::string text((std::istreambuf_iterator<char>(input)), {});
  const auto parsed =
      google::protobuf::util::JsonStringToMessage(text, &config);
  if (!parsed.ok()) {
    std::cerr << "metadata_daemon invalid SPDK JSON " << source << ": "
              << parsed << '\n';
    std::exit(1);
  }

  bool found_bdev_options = false;
  auto& subsystems = (*config.mutable_fields())["subsystems"];
  for (auto& sub : *subsystems.mutable_list_value()->mutable_values()) {
    auto& calls = (*sub.mutable_struct_value()->mutable_fields())["config"];
    if (!calls.has_list_value()) continue;
    for (auto& call : *calls.mutable_list_value()->mutable_values()) {
      auto& fields = *call.mutable_struct_value()->mutable_fields();
      const auto method = fields.find("method");
      if (method == fields.end()) continue;
      const auto name = method->second.string_value();
      if (name != "bdev_set_options" && name != "bdev_nvme_attach_controller") {
        continue;
      }
      auto& params = *fields["params"].mutable_struct_value()->mutable_fields();
      if (name == "bdev_set_options") {
        params["bdev_auto_examine"].set_bool_value(false);
        found_bdev_options = true;
      } else {
        const auto trtype = params.find("trtype");
        if (trtype != params.end() &&
            strcasecmp(trtype->second.string_value().c_str(), "rdma") == 0) {
          params["hostnqn"].set_string_value(hostnqn);
          const auto trsvcid = params.find("trsvcid");
          if (trsvcid != params.end()) {
            params["trsvcid"].set_string_value(spdk_env::BlobfsMetaNvmfTrsvcid(
                trsvcid->second.string_value()));
          }
        }
      }
    }
  }
  std::string output;
  if (!found_bdev_options ||
      !google::protobuf::util::MessageToJsonString(config, &output).ok()) {
    std::cerr << "metadata_daemon could not prepare SPDK JSON " << source
              << '\n';
    std::exit(1);
  }
  const auto path =
      std::filesystem::current_path() / "xz_run_new" / "tmp" /
      ("metadata_daemon_node" + std::to_string(node_id) + ".json");
  std::ofstream file(path);
  file << output << '\n';
  file.close();
  if (!file) {
    std::cerr << "metadata_daemon could not write SPDK JSON " << path << '\n';
    std::exit(1);
  }
  return path.string();
}

class Properties {
 public:
  [[nodiscard]] std::string GetProperty(
      const std::string& key,
      const std::string& default_value = std::string()) const {
    auto it = properties_.find(key);
    if (properties_.end() == it) {
      return default_value;
    }
    return it->second;
  }
  void SetProperty(const std::string& key, const std::string& value) {
    properties_[key] = value;
  }
  [[nodiscard]] bool ContainsKey(const std::string& key) const {
    return properties_.find(key) != properties_.end();
  }

 private:
  std::map<std::string, std::string> properties_;
};

inline bool StrStartWith(const char* str, const char* pre) {
  return strncmp(str, pre, strlen(pre)) == 0;
}

void UsageMessage(const char* command) { std::cout << "Usage: " << command; }

void ParseCommandLine(int argc, const char* argv[], Properties& props) {
  int argindex = 1;
  while (argindex < argc && StrStartWith(argv[argindex], "-")) {
    if (strcmp(argv[argindex], "-p") == 0) {
      argindex++;
      if (argindex >= argc) {
        UsageMessage(argv[0]);
        std::cerr << "Missing argument value for -p" << std::endl;
        exit(1);
      }
      std::string prop(argv[argindex]);
      size_t eq = prop.find('=');
      if (eq == std::string::npos) {
        std::cerr << "Argument '-p' expected to be in key=value format"
                  << std::endl;
        exit(1);
      }
      props.SetProperty(Trim(prop.substr(0, eq)), Trim(prop.substr(eq + 1)));
      argindex++;
    } else {
      UsageMessage(argv[0]);
      std::cerr << "Unknown option '" << argv[argindex] << "'" << std::endl;
      exit(1);
    }
  }
  if (argindex == 1 || argindex != argc) {
    UsageMessage(argv[0]);
    exit(1);
  }
}

const std::string kUnknown = "unknown";
}  // namespace

int main(const int argc, const char* argv[]) {
  Properties props;
  ParseCommandLine(argc, argv, props);

  const std::string& nvmf_host_cpu_cores_str =
      props.GetProperty("kNvmfHostCpuCores", kUnknown);
  if (nvmf_host_cpu_cores_str == kUnknown) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "kNvmfHostCpuCores is missing");
    return 1;
  }
  auto nvmf_host_cpu_cores = my_config::ParseCpuList(nvmf_host_cpu_cores_str);

  const std::string& json_config_file =
      props.GetProperty("kConfigJsonPath", my_config::kUnsetFilePath);
  my_config::RequireReadableFilePathOrDie("kConfigJsonPath", json_config_file);

  my_config::g_xz_config.ApplyContainedKeys(props);
  my_config::g_xz_config.ValidateOrDie(my_config::Role::kCompute);

  const auto& config = my_config::g_xz_config;
  const int node_id = config.GetBlobfsProxyNodeId();
  const auto ips = spdk_env::BuildProxyIpMap(config.GetComputeNodeIds(),
                                             config.GetComputeNodeIpList());
  const auto self = ips.find(node_id);
  in_addr address{};
  if (node_id < 0 || self == ips.end() ||
      self->second != config.GetBlobfsProxyIp() ||
      inet_pton(AF_INET, self->second.c_str(), &address) != 1 ||
      address.s_addr == INADDR_ANY) {
    std::cerr
        << "metadata_daemon requires a configured node ID and matching IP\n";
    return 1;
  }

  const auto now = std::chrono::duration_cast<std::chrono::nanoseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();
  const std::string instance_id =
      std::to_string(getpid()) + "-" + std::to_string(now);
  const spdk_env::ProxyMember member{
      static_cast<uint32_t>(node_id), instance_id,
      spdk_env::FormatProxyMemberName(node_id, instance_id)};
  const std::string hostnqn = spdk_env::BuildProxyHostNqn(member);
  const auto proxy_json = WriteProxyConfig(json_config_file, node_id, hostnqn);

  cpu_set_t app_cores;
  if (sched_getaffinity(0, sizeof(app_cores), &app_cores) != 0) return 1;
  for (int core : nvmf_host_cpu_cores) CPU_CLR(core, &app_cores);
  if (sched_setaffinity(0, sizeof(app_cores), &app_cores) != 0) return 1;
  pthread_setname_np(pthread_self(), "metadata_daemon");
  constexpr int kMetadataDaemonSpdkMemSizeMb = 8192;
  spdk_env::DistributedEnvApp app(
      config.GetZookeeperServerHost(),
      spdk_env::ZookeeperClient::kZkRequestedTimeoutMs);
  auto* zk = app.GetZkClient();
  const auto parent = zk->EnsureParentPaths(
      {spdk_env::kZkRootNode + spdk_env::kBlockAllocStateRootZkNode,
       spdk_env::kZkRootNode + spdk_env::kBlobfsProxyRootZkNode,
       spdk_env::kZkRootNode + spdk_env::kBlobfsProxyMembersZkNode,
       spdk_env::kZkRootNode + spdk_env::kBlobfsProxyOwnersZkNode,
       spdk_env::kZkRootNode + spdk_env::kBlobfsProxyLastMountZkNode,
       spdk_env::kZkRootNode + spdk_env::kBlobfsProxyPoolReadyZkNode});
  if (!parent.ok()) {
    std::cerr << "metadata_daemon cannot create ZooKeeper paths: "
              << parent.ToString() << '\n';
    return 1;
  }
  const uint64_t start_epoch = zk->SessionEpoch();
  spdk_env::BlobfsFileEnvServer file_server(
      config.GetBlobfsProxyPort(), config.GetStorageNodeNamesForEachCopy(),
      config.GetBlobfsPartitionCount(), config.GetBlobfsLayoutPublish(),
      node_id, instance_id, hostnqn, &app);

  std::thread monitor([&] {
    auto suspended_since = std::chrono::steady_clock::now();
    bool suspended = false;
    for (;;) {
      const auto state = zk->SessionState();
      const auto current = std::chrono::steady_clock::now();
      if (state != spdk_env::ZkSessionState::kSuspended || !suspended) {
        suspended_since = current;
      }
      suspended = state == spdk_env::ZkSessionState::kSuspended;
      if (zk->SessionEpoch() != start_epoch ||
          state == spdk_env::ZkSessionState::kExpired ||
          (suspended &&
           current - suspended_since >=
               std::chrono::milliseconds(
                   spdk_env::ZookeeperClient::kZkSuspendedWaitMs))) {
        file_server.StepDownBlockAlloc();
        file_server.CloseLocalWriteAdmission();
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "metadata_daemon lost ZooKeeper session node=", node_id);
        _exit(1);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  });

  app.StartNvmf(nvmf_host_cpu_cores, proxy_json, kMetadataDaemonSpdkMemSizeMb,
                /*json_config_ignore_errors=*/true);
  if (sched_setaffinity(0, sizeof(app_cores), &app_cores) != 0) std::abort();
  file_server.Start();
  file_server.StartBlockAllocElection();
  thread_safe_print::ThreadSafePrintLine("METADATA_DAEMON_READY");
  monitor.join();
}
