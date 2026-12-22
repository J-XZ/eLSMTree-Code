#include "client/compaction_idle.h"
#include "elsmtree_ha_probe.h"
#include "mytest/my_config.h"
#include "xzxz.grpc.pb.h"
#include "xzxz_grpc_client.h"

#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <iostream>
#include <memory>
#include <poll.h>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <time.h>
#include <unistd.h>
#include <vector>

namespace {

#ifdef ELSMTREE_HA_FA_TS
uint64_t RealtimeNs() {
  timespec ts{};
  clock_gettime(CLOCK_REALTIME, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

uint64_t MonoNs() {
  timespec ts{};
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}
#endif

void CtlTs(const char* tag) {
#ifdef ELSMTREE_HA_FA_TS
  std::cerr << ("FA_TS tag=" + std::string(tag) +
                " realtime_ns=" + std::to_string(RealtimeNs()) +
                " mono_ns=" + std::to_string(MonoNs()) + "\n");
#else
  (void)tag;
#endif
}

void PrintUsage(const char* argv0, std::ostream& out) {
  out << "usage:\n"
      << "  Compute HA:\n"
      << "    " << argv0 << " active-main ENDPOINT...\n"
      << "    " << argv0 << " fail-compute DEAD_NODE_ID [host:port]\n"
      << "    " << argv0
      << " wait-main-ready OLD_ID OLD_BOOT TARGET_ID START_MS MAIN_ENDPOINT "
         "SURVIVOR...\n"
      << "  Storage HA:\n"
      << "    " << argv0 << " freeze|unfreeze|apply|freeze-apply [host:port]\n"
      << "    " << argv0
      << " armed-failover-recover TOKEN NEW_IPS OLD_IPS COPY_IP COPY_PORT NQNS "
         "TRSVCIDS SLOT [host:port]\n"
      << "    " << argv0
      << " add STAGE NEW_IPS OLD_IPS COPY_IP COPY_PORT NQNS TRSVCIDS SLOT "
         "[host:port]\n"
      << "    " << argv0
      << " takeover-slot SLOT NEW_OWNER_NODE_ID NEW_OWNER_EPOCH [host:port]\n"
      << "  Runtime Control:\n"
      << "    " << argv0 << " pause-compaction|enable-compaction [host:port]\n"
      << "    " << argv0
      << " set-replication-batch-size|set-post-failover-replication-batch-size "
         "BATCH_SIZE [host:port]\n"
      << "    " << argv0
      << " flush-pending-replication [TIMEOUT_MS] [host:port]\n"
      << "    " << argv0 << " wait-compaction-idle [TIMEOUT_SEC] [host:port]\n"
      << "    " << argv0 << " get-property NAME [host:port]\n";
}

template <typename Integer>
bool ParseNumber(const char* arg, Integer* value) {
  const std::string_view text(arg);
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), *value);
  return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

std::string DefaultAddress() {
  return std::string("127.0.0.1:") +
         std::to_string(my_config::kCompiledDbRpcServerPort);
}

using Clock = std::chrono::system_clock;
using namespace std::chrono_literals;

template <class Method, class Arg, class Reply>
bool ControlRpc(const std::string& address, Method method, const Arg& arg,
                Reply* reply, Clock::time_point deadline, bool quiet = false) {
  grpc::ChannelArguments channel_args;
  channel_args.SetMaxReceiveMessageSize(64 * 1024 * 1024);
  auto stub = XzxzServiceTest::NewStub(grpc::CreateCustomChannel(
      address, grpc::InsecureChannelCredentials(), channel_args));
  grpc::ClientContext ctx;
  ctx.set_deadline(deadline);
  const auto status = (stub.get()->*method)(&ctx, arg, reply);
  if (!status.ok()) {
    if (!quiet)
      std::cerr << address << " RPC failed: " << status.error_message() << '\n';
    return false;
  }
  if constexpr (requires { reply->code(); }) {
    if (reply->code() != RPC_OK) {
      if (!quiet) {
        std::cerr << address << " code=" << reply->code() << " "
                  << reply->message() << '\n';
      }
      return false;
    }
  } else if (reply->status() != 0) {
    if (!quiet)
      std::cerr << address << " routing status=" << reply->status() << '\n';
    return false;
  }
  return true;
}

using Stub = XzxzServiceTest::Stub;

bool WaitCompactionIdle(const std::string& main, int seconds) {
  const auto deadline = Clock::now() + std::chrono::seconds(seconds);
  GetDbPropertyArg property;
  property.set_name("leveldb.compaction-idle");
  std::set<std::string> previous;
  int stable = 0;
  while (Clock::now() < deadline) {
    GetRoutingTableReply routes;
    if (!ControlRpc(main, &Stub::GetRoutingTable, GetRoutingTableArg{}, &routes,
                    std::min(deadline, Clock::now() + 5s)))
      return false;
    std::set<std::string> endpoints;
    for (const auto& entry : routes.table().entries())
      endpoints.insert(entry.rpc_endpoint());
    if (endpoints.empty() || endpoints.count("")) {
      std::cerr << "Missing compute endpoints in routing table\n";
      return false;
    }
    if (previous != endpoints) stable = 0;
    previous = endpoints;
    std::vector<std::future<GetDbPropertyReply>> samples;
    for (const auto& endpoint : endpoints) {
      samples.emplace_back(std::async(std::launch::async, [&, endpoint] {
        GetDbPropertyReply reply;
        if (!ControlRpc(endpoint, &Stub::GetDbProperty, property, &reply,
                        std::min(deadline, Clock::now() + 5s)))
          reply.set_code(RPC_IO_ERROR);
        return reply;
      }));
    }
    bool idle = true;
    for (auto& sample : samples) {
      const auto reply = sample.get();
      if (reply.code() != RPC_OK) return false;
      idle &= leveldb::CompactionIdleSatisfied(reply.value());
    }
    stable = idle ? stable + 1 : 0;
    if (stable == 3 && Clock::now() < deadline) return true;
    std::this_thread::sleep_until(std::min(deadline, Clock::now() + 2s));
  }
  std::cerr << "Timed out waiting for all compute nodes to become idle\n";
  return false;
}

bool WaitForTokenLine(const std::string& expected) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::minutes(30);
  std::string line;
  pollfd input{STDIN_FILENO, POLLIN, 0};
  while (true) {
    const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    if (remaining.count() <= 0) return false;
    const int ready = poll(&input, 1, static_cast<int>(remaining.count()));
    if (ready < 0 && errno == EINTR) continue;
    if (ready < 0 || (input.revents & (POLLERR | POLLNVAL))) return false;
    if (ready == 0) continue;

    char byte;
    const ssize_t n = read(STDIN_FILENO, &byte, 1);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return false;
    if (byte == '\n') return line == expected;
    line.push_back(byte);
    if (line.size() > expected.size()) return false;
  }
}

std::vector<std::string_view> ParseList(std::string_view text) {
  std::vector<std::string_view> entries;
  for (;;) {
    const auto comma = text.find(',');
    const auto entry = text.substr(0, comma);
    if (entry.empty() ||
        entry.find_first_of(" \t\r\n") != std::string_view::npos) {
      return {};
    }
    entries.push_back(entry);
    if (comma == std::string_view::npos) return entries;
    text.remove_prefix(comma + 1);
  }
}

bool ParseMemberEndpoint(std::string_view* ip, std::string_view* bdev) {
  const auto equal = ip->find('=');
  if (equal == std::string_view::npos) return true;
  const auto name = ip->substr(0, equal);
  ip->remove_prefix(equal + 1);
  if (name.empty() || ip->empty() || ip->find('=') != std::string_view::npos ||
      (!bdev->empty() && *bdev != name)) {
    return false;
  }
  *bdev = name;
  return true;
}

bool FillAddReplicaArg(char** argv, AddReplicaArg* arg) {
  const auto new_ips = ParseList(argv[3]);
  const auto old_ips = ParseList(argv[4]);
  const auto nqns = ParseList(argv[7]);
  const auto ports = ParseList(argv[8]);
  if (new_ips.empty() || old_ips.size() != new_ips.size() ||
      nqns.size() != new_ips.size() ||
      (ports.size() != 1 && ports.size() != new_ips.size())) {
    return false;
  }
  int copy_port;
  int slot;
  if (!ParseNumber(argv[6], &copy_port) || copy_port <= 0 ||
      copy_port > 65535 || !ParseNumber(argv[9], &slot) || slot < 0) {
    return false;
  }
  arg->set_copy_rpc_ip(argv[5]);
  arg->set_copy_rpc_port(copy_port);
  arg->set_slot(slot);
  for (size_t i = 0; i < new_ips.size(); ++i) {
    auto new_ip = new_ips[i];
    auto old_ip = old_ips[i];
    std::string_view bdev;
    if (!ParseMemberEndpoint(&new_ip, &bdev) ||
        !ParseMemberEndpoint(&old_ip, &bdev)) {
      return false;
    }
    auto* member = arg->add_members();
    if (!bdev.empty()) member->set_bdev_name(bdev.data(), bdev.size());
    member->set_new_storage_ip(new_ip.data(), new_ip.size());
    member->set_old_storage_ip(old_ip.data(), old_ip.size());
    member->set_nqn(nqns[i].data(), nqns[i].size());
    const auto port = ports.size() == 1 ? ports.front() : ports[i];
    member->set_trsvcid(port.data(), port.size());
  }
  return true;
}

template <typename Reply>
std::unique_ptr<AsyncClientCallBaseWithType<Reply>> CheckSyncRpc(
    std::unique_ptr<AsyncClientCallBaseWithType<Reply>> call,
    const char* method, const char* done_tag = nullptr) {
  if (done_tag) CtlTs(done_tag);
  const auto& status = *call->GetStatus();
  if (!status.ok()) {
    std::cerr << "cluster_ctl: " << method
              << " failed: " << status.error_message() << '\n';
    return nullptr;
  }
  const auto& reply = call->GetReplyConstRef();
  if constexpr (requires { reply.ok(); }) {
    if (!reply.ok()) {
      std::cerr << reply.error() << '\n';
      return nullptr;
    }
  } else if constexpr (requires { reply.error(); }) {
    if (!reply.error().empty()) {
      std::cerr << "cluster_ctl: " << method << " error: " << reply.error()
                << '\n';
      return nullptr;
    }
  }
  return call;
}

#define CTL_SYNC_RPC(client, method, arg, ...)         \
  CheckSyncRpc(XZ_GRPC_SYNC_CALL(client, method, arg), \
               #method __VA_OPT__(, ) __VA_ARGS__)

int DoAddReplicaStage(XzxzClient<XzxzServiceTest, 1>* client, int stage,
                      AddReplicaArg arg) {
  arg.set_stage(stage);
  CtlTs(arg.stage() == 0 ? "ctl_add_stage0_enter" : "ctl_add_stage1_enter");
  return CTL_SYNC_RPC(
             client, AddReplica, arg,
             arg.stage() == 0 ? "ctl_add_stage0_done" : "ctl_add_stage1_done")
             ? 0
             : 1;
}

}  // namespace

int main(int argc, char** argv) {
  if (argc < 2) {
    PrintUsage(argv[0], std::cerr);
    return 2;
  }

  const std::string cmd = argv[1];
  if (cmd == "-h" || cmd == "--help") {
    PrintUsage(argv[0], std::cout);
    return 0;
  }
  std::string address = DefaultAddress();

  if (cmd == "active-main") {
    if (argc < 3) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    GetMainAuthorityArg request;
    request.set_wait_ready(false);
    const auto deadline = Clock::now() + 2s;
    std::vector<std::future<GetMainAuthorityReply>> probes;
    for (int i = 2; i < argc; ++i) {
      const std::string endpoint = argv[i];
      probes.emplace_back(
          std::async(std::launch::async, [endpoint, request, deadline] {
            GetMainAuthorityReply reply;
            if (!ControlRpc(endpoint, &Stub::GetMainAuthority, request, &reply,
                            deadline, true)) {
              reply.set_ready(false);
            }
            return reply;
          }));
    }
    bool found = false;
    GetMainAuthorityReply best;
    for (auto& probe : probes) {
      const auto reply = probe.get();
      if (!reply.ready() || reply.main_rpc_endpoint().empty()) continue;
      if (!found || reply.authority_epoch() > best.authority_epoch()) {
        best = reply;
        found = true;
      }
    }
    if (!found) {
      std::cerr << "cluster_ctl: no active main found\n";
      return 1;
    }
    std::cout << best.main_node_id() << ' ' << best.main_rpc_endpoint() << '\n';
    return 0;
  }

  if (cmd == "wait-main-ready") {
    uint32_t old, target;
    uint64_t boot;
    int64_t start;
    if (argc < 8 || !ParseNumber(argv[2], &old) ||
        !ParseNumber(argv[3], &boot) || !boot ||
        !ParseNumber(argv[4], &target) || !ParseNumber(argv[5], &start)) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    GetMainAuthorityArg request;
    request.set_wait_ready(true);
    request.set_wait_old_node_id(old);
    request.set_wait_old_boot_inc(boot);
    const auto deadline = Clock::now() + 30s;
    GetMainAuthorityReply main;
    for (int i = 6; i < argc; ++i) {
      GetMainAuthorityReply reply;
      if (!ControlRpc(argv[i], &Stub::GetMainAuthority, request, &reply,
                      deadline) ||
          !reply.ready() || !reply.authority_epoch() ||
          reply.main_node_id() != target || !reply.main_boot_inc() ||
          (target == old && reply.main_boot_inc() == boot) ||
          reply.main_rpc_endpoint() != argv[6] ||
          (i > 6 && (reply.main_boot_inc() != main.main_boot_inc() ||
                     reply.authority_epoch() != main.authority_epoch()))) {
        std::cerr << "inconsistent main authority at " << argv[i] << '\n';
        return 1;
      }
      if (i == 6) main = reply;
    }
    const auto end = std::chrono::duration_cast<std::chrono::milliseconds>(
        Clock::now().time_since_epoch());
    std::cout << "FAIL_MAIN_RESULT status=READY old_node_id=" << old
              << " old_boot_inc=" << boot << " main_node_id=" << target
              << " main_boot_inc=" << main.main_boot_inc()
              << " authority_epoch=" << main.authority_epoch()
              << " main_rpc_endpoint=" << argv[6]
              << " elapsed_ms=" << end.count() - start << '\n';
    return 0;
  }

  if (cmd == "wait-compaction-idle" || cmd == "flush-pending-replication") {
    const bool wait = cmd == "wait-compaction-idle";
    int timeout = wait ? 1800 : 60000;
    if (argc >= 3 &&
        std::string_view(argv[argc - 1]).find(':') != std::string_view::npos) {
      address = argv[--argc];
    }
    if (argc > 3 || (argc == 3 && !ParseNumber(argv[2], &timeout)) ||
        timeout <= 0 || (!wait && timeout > 86400000)) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (wait) return WaitCompactionIdle(address, timeout) ? 0 : 1;
    FlushPendingReplicationArg arg;
    arg.set_timeout_ms(timeout);
    FlushPendingReplicationReply reply;
    if (!ControlRpc(address, &Stub::FlushPendingReplication, arg, &reply,
                    Clock::now() + std::chrono::milliseconds(timeout) + 1s))
      return 1;
    if (reply.timed_out()) {
      std::cerr << "Replication flush timed out\n";
      return 1;
    }
    return 0;
  }
  if (cmd == "get-property" || cmd == "set-replication-batch-size" ||
      cmd == "set-post-failover-replication-batch-size") {
    if (argc < 3 || argc > 4 || !*argv[2]) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 4) address = argv[3];
    if (cmd == "get-property") {
      GetDbPropertyArg arg;
      arg.set_name(argv[2]);
      GetDbPropertyReply reply;
      if (!ControlRpc(address, &Stub::GetDbProperty, arg, &reply,
                      Clock::now() + 30s))
        return 1;
      std::cout << reply.value() << '\n';
      return 0;
    }
    int size;
    if (!ParseNumber(argv[2], &size) || size < 0) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    SetReplicationBatchSizeArg arg;
    arg.set_batch_size(size);
    arg.set_post_failover(cmd == "set-post-failover-replication-batch-size");
    SetReplicationBatchSizeReply reply;
    return ControlRpc(address, &Stub::SetReplicationBatchSize, arg, &reply,
                      Clock::now() + 5s)
               ? 0
               : 1;
  }

  int slot = -1;
  int stage = 0;
  AddReplicaArg replacement;
  uint32_t node_id = 0;
  uint64_t owner_epoch = 0;
  if (cmd == "armed-failover-recover") {
    if ((argc != 10 && argc != 11) || argv[2][0] == '\0' ||
        !FillAddReplicaArg(argv, &replacement)) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 11) address = argv[10];
  } else if (cmd == "takeover-slot") {
    if (argc < 5 || argc > 6 || !ParseNumber(argv[2], &slot) || slot < 0 ||
        !ParseNumber(argv[3], &node_id) ||
        !ParseNumber(argv[4], &owner_epoch) || owner_epoch == 0) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 6) address = argv[5];
  } else if (cmd == "fail-compute") {
    if (argc < 3 || argc > 4 || !ParseNumber(argv[2], &node_id)) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 4) address = argv[3];
  } else if (cmd == "freeze" || cmd == "unfreeze" || cmd == "apply" ||
             cmd == "freeze-apply" || cmd == "pause-compaction" ||
             cmd == "enable-compaction") {
    if (argc > 3) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 3) {
      address = argv[2];
    }
  } else if (cmd == "add") {
    if ((argc != 10 && argc != 11) || !ParseNumber(argv[2], &stage) ||
        (stage != 0 && stage != 1) || !FillAddReplicaArg(argv, &replacement)) {
      PrintUsage(argv[0], std::cerr);
      return 2;
    }
    if (argc == 11) {
      address = argv[10];
    }
  } else {
    PrintUsage(argv[0], std::cerr);
    return 2;
  }

  XzxzClient<XzxzServiceTest, 1> client(address, 1, {}, "cluster_ctl", 100,
                                        1000);
  CtlTs("ctl_wait_ready_enter");
  const auto deadline =
      std::chrono::system_clock::now() + std::chrono::seconds(30);
  if (!client.WaitUntilReady(deadline)) {
    CtlTs("ctl_wait_ready_fail");
    std::cerr << "cluster_ctl: coordinator not ready at " << address << "\n";
    return 1;
  }
  CtlTs("ctl_wait_ready_done");

  if (cmd == "takeover-slot") {
    TakeoverReplicaSlotArg arg;
    arg.set_slot(slot);
    arg.set_new_owner_node_id(node_id);
    arg.set_new_owner_epoch(owner_epoch);
    arg.set_orchestrate(true);
    auto call = CTL_SYNC_RPC(&client, TakeoverReplicaSlot, arg);
    if (!call) return 1;
    const auto& reply = call->GetReplyConstRef();
    std::cout << "owner_epoch=" << reply.owner_epoch()
              << " recovered_watermark=" << reply.recovered_watermark()
              << " recovered_files=" << reply.recovered_files() << '\n';
    return 0;
  }
  if (cmd == "fail-compute") {
    FailComputeNodeArg arg;
    arg.set_dead_node_id(node_id);
    auto call = CTL_SYNC_RPC(&client, FailComputeNode, arg);
    if (!call) return 1;
    return 0;
  }

  auto do_freeze = [&]() -> int {
    SetStorageFrozenArg arg;
    arg.set_frozen(true);
    arg.set_epoch(1);
    CtlTs("ctl_freeze_rpc_enter");
    return CTL_SYNC_RPC(&client, SetStorageFrozen, arg, "ctl_freeze_rpc_done")
               ? 0
               : 1;
  };

  auto do_unfreeze = [&]() -> int {
    SetStorageFrozenArg arg;
    arg.set_frozen(false);
    arg.set_epoch(0);
    CtlTs("ctl_unfreeze_rpc_enter");
    return CTL_SYNC_RPC(&client, SetStorageFrozen, arg, "ctl_unfreeze_rpc_done")
               ? 0
               : 1;
  };

  auto do_apply = [&](bool defer_unfreeze = false) -> int {
    ApplyStorageFailoverArg arg;
    arg.set_defer_unfreeze(defer_unfreeze);
    CtlTs("ctl_apply_rpc_enter");
    return CTL_SYNC_RPC(&client, ApplyStorageFailover, arg,
                        "ctl_apply_rpc_done")
               ? 0
               : 1;
  };

  if (cmd == "armed-failover-recover") {
    const std::string token = argv[2];
    std::signal(SIGPIPE, SIG_IGN);
    std::cout << "READY " << token << "\n" << std::flush;
    if (!std::cout || !WaitForTokenLine("GO " + token)) {
      std::cerr << "cluster_ctl: GO handshake failed\n";
      return 1;
    }

    CtlTs("ctl_armed_go_recv");
    CtlTs("ctl_freeze_apply_enter");
    const int freeze_rc = do_freeze();
    if (freeze_rc != 0) {
      std::cout << "ERR freeze\n" << std::flush;
      return freeze_rc;
    }
    std::cout << "FREEZE_OK " << token << "\n" << std::flush;
    const int apply_rc = do_apply(true);
    CtlTs("ctl_freeze_apply_done");

    if (apply_rc != 0) {
      std::cout << "ERR apply\n" << std::flush;
      return apply_rc;
    }
    std::cout << "APPLY_OK " << token << "\n" << std::flush;
    if (DoAddReplicaStage(&client, 0, replacement) != 0) {
      std::cout << "ERR stage0\n" << std::flush;
      CtlTs("ctl_exit");
      return 1;
    }
    if (do_unfreeze() != 0) {
      std::cout << "ERR unfreeze\n" << std::flush;
      CtlTs("ctl_exit");
      return 1;
    }
    std::cout << "ADD_STAGE0_OK " << token << "\n" << std::flush;
    if (!std::cout || !WaitForTokenLine("ADD_STAGE1_GO " + token)) {
      std::cerr << "cluster_ctl: ADD_STAGE1_GO handshake failed\n";
      CtlTs("ctl_exit");
      return 1;
    }
    if (DoAddReplicaStage(&client, 1, replacement) != 0) {
      std::cout << "ERR stage1\n" << std::flush;
      CtlTs("ctl_exit");
      return 1;
    }
    std::cout << "ADD_STAGE1_OK " << token << "\n" << std::flush;
    CtlTs("ctl_exit");
    return 0;
  }

  if (cmd == "pause-compaction" || cmd == "enable-compaction") {
    const bool pause = cmd == "pause-compaction";
    CtlTs(pause ? "ctl_pause_compaction_enter" : "ctl_enable_compaction_enter");
    if (pause) {
      PauseCompactionArg arg;
      return CTL_SYNC_RPC(&client, PauseCompaction, arg,
                          "ctl_pause_compaction_done")
                 ? 0
                 : 1;
    } else {
      EnableCompactionArg arg;
      return CTL_SYNC_RPC(&client, EnableCompaction, arg,
                          "ctl_enable_compaction_done")
                 ? 0
                 : 1;
    }
  }

  if (cmd == "unfreeze") {
    return do_unfreeze();
  }

  if (cmd == "freeze") {
    return do_freeze();
  }

  if (cmd == "apply") {
    return do_apply();
  }

  if (cmd == "freeze-apply") {
    CtlTs("ctl_freeze_apply_enter");
    const int freeze_rc = do_freeze();
    if (freeze_rc != 0) {
      return freeze_rc;
    }
    const int apply_rc = do_apply();
    CtlTs("ctl_freeze_apply_done");
    return apply_rc;
  }

  const int add_rc = DoAddReplicaStage(&client, stage, replacement);
  CtlTs("ctl_exit");
  return add_rc;
}
