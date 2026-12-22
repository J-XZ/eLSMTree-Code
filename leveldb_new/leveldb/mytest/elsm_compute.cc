#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/zookeeper_client.h"
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>
#include <filesystem>
#include <arpa/inet.h>
#include "db/db_impl.h"
#include "distributed_env_util/xz_wait_simple_rpc.h"
#include "mytest/compute_cli.h"
#include "leveldb/cache.h"
#include "leveldb/db.h"
#include "distributed_env_util/const_value.h"
#include <csignal>
#include <fcntl.h>
#include <iostream>
#include <memory>
#include <unistd.h>

using namespace compute_cli;

namespace {
int g_stop_pipe[2] = {-1, -1};

void HandleStopSignal(int) {
  if (g_stop_pipe[1] >= 0) {
    const char byte = 1;
    const int saved = errno;
    ssize_t n;
    do {
      n = write(g_stop_pipe[1], &byte, 1);
    } while (n < 0 && errno == EINTR);
    errno = saved;
  }
}
std::vector<int> Cores(const Properties& props, const char* key,
                       bool report_missing = true) {
  const std::string value = props.GetProperty(key, "unknown");
  if (value != "unknown") return my_config::ParseCpuList(value);
  if (report_missing) std::cerr << key << " is missing\n";
  return {};
}

bool Reopen(const Properties& props) {
  return props.GetProperty("elsm.reopen") == "1";
}

int RestoreStorage(std::string& json, const std::string& local_ip, int copies) {
  using namespace spdk_env;
  namespace fs = std::filesystem;
  auto& config = my_config::g_xz_config;
  ZookeeperClient zk(config.GetZookeeperServerHost(), 5000);
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (zk.SessionState() != ZkSessionState::kConnected) {
    Require(std::chrono::steady_clock::now() < deadline,
            "ZooKeeper connection timeout");
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  leveldb::MainAuthorityRecord authority;
  int32_t version;
  CheckStatus(zk.ReadMainAuthority(&authority, &version),
              "read reopen authority");
  Require(authority.state == leveldb::MainAuthorityState::kReady &&
              authority.current_primary_slot <= static_cast<uint32_t>(copies),
          "invalid reopen authority");
  const auto& groups = config.GetStorageNodeNamesForEachCopy();
  const auto& prefix = config.GetClusterIpPrefix();
  std::map<std::string, std::string> replacements;
  for (int slot = 0; slot <= copies; ++slot) {
    std::string data;
    auto status = zk.GetNodeDataSync(SlotReplaceZkPath(slot), &data);
    if (status.IsNotFound()) continue;
    CheckStatus(status, "read slot replacement");
    SlotReplaceRecord record;
    const auto& names = groups.at(slot);
    Require(ParseSlotReplaceRecord(data, &record) &&
                record.slot == static_cast<uint64_t>(slot) &&
                record.members.size() == names.size(),
            "invalid slot replacement");
    for (const auto& member : record.members) {
      in_addr addr{};
      Require(member.new_ip.starts_with(prefix) &&
                  inet_pton(AF_INET, member.new_ip.c_str(), &addr) == 1 &&
                  std::find(names.begin(), names.end(), member.bdev_name) !=
                      names.end() &&
                  replacements.emplace(member.bdev_name, member.new_ip).second,
              "invalid storage binding");
    }
  }
  if (replacements.empty()) return authority.current_primary_slot;
  std::ifstream input(json);
  std::string bytes((std::istreambuf_iterator<char>(input)), {});
  google::protobuf::Struct root;
  Require(google::protobuf::util::JsonStringToMessage(bytes, &root).ok(),
          "invalid SPDK JSON");
  bool changed = false;
  std::set<std::string> found;
  for (auto& sub : *(*root.mutable_fields())["subsystems"]
                        .mutable_list_value()
                        ->mutable_values()) {
    auto& fields = *sub.mutable_struct_value()->mutable_fields();
    for (auto& item :
         *fields["config"].mutable_list_value()->mutable_values()) {
      auto& call = *item.mutable_struct_value()->mutable_fields();
      if (call["method"].string_value() != "bdev_nvme_attach_controller")
        continue;
      auto& params = *call["params"].mutable_struct_value()->mutable_fields();
      if (params["trtype"].string_value() != "RDMA") continue;
      auto it = replacements.find(params["name"].string_value() + "n1");
      if (it == replacements.end()) continue;
      found.insert(it->first);
      changed |= params["traddr"].string_value() != it->second ||
                 config.GetStorageNodeIpMap().at(it->first) != it->second;
      params["traddr"].set_string_value(it->second);
    }
  }
  Require(found.size() == replacements.size(),
          "missing replacement RDMA controller");
  if (changed) {
    config.ReplaceStorageNodeIps({replacements.begin(), replacements.end()});
    auto dir = fs::canonical(json).parent_path();
    while (dir != dir.root_path() && dir.filename() != "xz_run_new")
      dir = dir.parent_path();
    Require(dir.filename() == "xz_run_new", "cannot locate runtime directory");
    auto id = my_config::LastOctetAfterPrefix(local_ip, prefix) - 1;
    json = (dir / "tmp" /
            ("eLSM_daemon_node" + std::to_string(id) + "_" +
             std::to_string(getpid()) + ".json"))
               .string();
    bytes.clear();
    Require(google::protobuf::util::MessageToJsonString(root, &bytes).ok(),
            "serialize SPDK JSON");
    std::ofstream out(json);
    out << bytes;
    out.close();
    Require(out.good(), "cannot write " + json);
  }
  return authority.current_primary_slot;
}

leveldb::Options ComputeOptions(const Properties& props,
                                leveldb::ClientType type, bool takeover) {
  leveldb::g_nvmf_host_cpu_cores = Cores(props, "kNvmfHostCpuCores");
  leveldb::g_xzdk_reactor_cores = my_config::ParseCpuList(
      props.GetProperty("kXzDKReactorCores", "unknown"));
  const bool main = type == leveldb::kMain;
  const auto db_server = Cores(props, "kDbRpcServerCpuCores");
  const auto db_client = Cores(props, "kDbRpcClientCpuCores");
  const auto subcompaction = Cores(props, "kSubCompactionWorkerCpuCores", main);
  const int bg_core = Number(props, "kLeveldbBgWorkCore", -1);
  Require(bg_core >= 0, "kLeveldbBgWorkCore must be nonnegative");
  const int dispatch_core = Number(props, "kDispatchApplyCore", -1);
  Require(dispatch_core >= 0, "kDispatchApplyCore must be nonnegative");
  leveldb::g_dispatch_apply_core = dispatch_core;
  const int main_edit_core = Number(props, "kMainEditApplyCore", -1);
  Require(main_edit_core >= -1 && main_edit_core < CPU_SETSIZE,
          "kMainEditApplyCore must be -1 or a valid CPU id");
  leveldb::g_main_edit_apply_core = main_edit_core;
  const std::string write_reply_prop =
      props.GetProperty("kWriteReplyCores", "");
  leveldb::g_write_reply_cores =
      write_reply_prop.empty() ? std::vector<int>{}
                               : my_config::ParseCpuList(write_reply_prop);
  for (int core : leveldb::g_write_reply_cores) {
    Require(core >= 0, "kWriteReplyCores must contain nonnegative CPU ids");
  }
  std::string json =
      props.GetProperty("kConfigJsonPath", my_config::kUnsetFilePath);
  my_config::RequireReadableFilePathOrDie("kConfigJsonPath", json);
  auto& config = my_config::g_xz_config;
  config.ApplyContainedKeys(props);
  config.ValidateOrDie(my_config::Role::kCompute);
  Require(!config.GetDbPath().empty(), "LevelDB db path is missing");

  std::unique_ptr<xz_wait_simple_rpc::Server> join;
  if (!main) {
    const int index = Number(props, "kWhichClient", -1);
    join = std::make_unique<xz_wait_simple_rpc::Server>(
        config.GetClientNodeRpcIpList().at(index),
        config.GetClientNodeRpcPortList().at(index));
  }
  const int copies = Number(props, "kCopyCnt", 0);
  const auto& local_ip = main ? config.GetMainNodeIp()
                              : config.GetClientNodeRpcIpList().at(
                                    Number(props, "kWhichClient", -1));
  const int primary =
      takeover || Reopen(props) ? RestoreStorage(json, local_ip, copies) : 0;
  leveldb::Options options{type,
                           db_server,
                           db_client,
                           subcompaction,
                           bg_core,
                           takeover ? 0 : Number(props, "kClientCnt", 0),
                           Number(props, "kWhichClient", 0),
                           copies,
                           primary,
                           json,
                           config.GetDbRpcServerPort(),
                           config.GetMainNodeIp()};
  if (takeover) options.client_cnt = Number(props, "kClientCnt", 0);
  if (join) Require(join->WaitForMessage() == "run", "invalid join command");
  options.write_buffer_size = leveldb::config::kMemTableMaxSize;
  options.max_file_size = leveldb::config::kMaxFileSizeIncludeDataBlocks;
  if (leveldb::config::kMaxOpenFiles > 0) {
    options.max_open_files = leveldb::config::kMaxOpenFiles;
  }
  options.compression = leveldb::kNoCompression;
  options.block_restart_interval = leveldb::config::kBlockRestartInterval;
  Require(Number(props, "leveldb.filter_bits", 0) <= 0,
          "leveldb.filter_bits > 0 is unsupported");
  Require(props.GetProperty("leveldb.destroy", "false") != "true",
          "leveldb.destroy=true is unsupported");
  return options;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    bool takeover = false;
    bool main_kind = false;
    int count = 1;
    for (int i = 1; i < argc; ++i) {
      if (std::string_view(argv[i]) == "--kind=main") {
        main_kind = true;
      } else if (std::string_view(argv[i]) == "--takeover") {
        Require(!takeover, "duplicate --takeover");
        takeover = true;
      } else {
        argv[count++] = argv[i];
        if (i + 1 < argc) argv[count++] = argv[++i];
      }
    }
    const auto props = ParseProperties(count, argv);
    const auto kind = props.GetProperty("kind", main_kind ? "main" : "");
    Require(!main_kind || kind == "main", "conflicting compute role");
    Require(kind == "main" || kind == "client", "kind must be main or client");
    Require(!takeover || kind == "main", "--takeover requires main");
    Require(pipe2(g_stop_pipe, O_CLOEXEC | O_NONBLOCK) == 0, "pipe2 failed");
    auto options = ComputeOptions(
        props, kind == "main" ? leveldb::kMain : leveldb::kClient, takeover);
    options.create_if_missing = !takeover && !Reopen(props);
    std::unique_ptr<leveldb::Cache> cache;
    if (leveldb::config::kBlockCacheSize > 0) {
      cache.reset(leveldb::NewLRUCache(leveldb::config::kBlockCacheSize));
      options.block_cache = cache.get();
    }
    leveldb::DB* db = nullptr;
    const auto open =
        takeover ? leveldb::DBImpl::OpenForMainTakeover : leveldb::DB::Open;
    CheckStatus(open(options, my_config::g_xz_config.GetDbPath(), &db), "open");
    std::unique_ptr<leveldb::DB> owner(db);
    struct sigaction sa{};
    sa.sa_handler = HandleStopSignal;
    sigemptyset(&sa.sa_mask);
    Require(sigaction(SIGTERM, &sa, nullptr) == 0 &&
                sigaction(SIGINT, &sa, nullptr) == 0,
            "sigaction failed");
    auto* impl = static_cast<leveldb::DBImpl*>(db);
    impl->SetStopPipe(g_stop_pipe[1]);
    const auto marker = props.GetProperty("elsm.ready_file");
    if (!marker.empty()) {
      std::ofstream out(marker);
      out << "ready\n" << leveldb::ProcessBootInc() << "\n";
      out.close();
      Require(out.good(), "cannot write ready file " + marker);
    }
    int flags = fcntl(g_stop_pipe[0], F_GETFL, 0);
    Require(
        flags >= 0 && fcntl(g_stop_pipe[0], F_SETFL, flags & ~O_NONBLOCK) == 0,
        "cannot configure stop pipe");
    char byte = 0;
    ssize_t n;
    do {
      n = read(g_stop_pipe[0], &byte, 1);
    } while (n < 0 && errno == EINTR);
    Require(n == 1, "cannot read stop pipe");
    CheckStatus(impl->CloseExplicitly(), "close");
    owner.reset();
    return EXIT_SUCCESS;
  } catch (const std::exception& error) {
    std::cerr << "eLSM_daemon: " << error.what() << std::endl;
    return EXIT_FAILURE;
  }
}
