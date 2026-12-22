#include "xz_rpc.h"
#include "db/cluster_join.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/send_request_to_core.h"
#include "distributed_env_util/xz_ib_wrap.h"
#include "distributed_env_util/xz_rpc_arg_struct.h"
#include "distributed_env_util/xz_rpc_while_thread.h"
#include "distributed_env_util/xz_sock_wrapper.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "rte_memcpy.h"
#include "spdk/bdev.h"
#include "spdk/bdev_module.h"
#include "spdk/env.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <charconv>
#include "spdk/thread.h"
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ifaddrs.h>
#include <infiniband/verbs.h>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <random>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace spdk_env {
std::vector<int> storage_node_spdk_reactor_cores;

std::atomic<uint64_t> unfinished_read_requests{0};
}  // namespace spdk_env

namespace spdk_env {

thread_local int who_am_i = -1;

namespace {

template <typename Match>
bool FindLocalIpv4(Match match) {
  ifaddrs* addresses = nullptr;
  if (getifaddrs(&addresses) == -1) return false;
  const std::unique_ptr<ifaddrs, decltype(&freeifaddrs)> interfaces(
      addresses, freeifaddrs);
  for (auto* iface = interfaces.get(); iface; iface = iface->ifa_next) {
    if (!iface->ifa_addr || iface->ifa_addr->sa_family != AF_INET) continue;
    const auto& addr =
        reinterpret_cast<sockaddr_in*>(iface->ifa_addr)->sin_addr;
    char ip[INET_ADDRSTRLEN];
    if (inet_ntop(AF_INET, &addr, ip, sizeof(ip)) && match(ip)) break;
  }
  return true;
}

constexpr struct {
  const char* name;
  size_t size;
  size_t capacity;
} kMemoryPoolClasses[] = {
    {"XzDKPool4K", 4 * 1024, 16384},    {"XzDKPool8K", 8 * 1024, 8192},
    {"XzDKPool16K", 16 * 1024, 8192},   {"XzDKPool32K", 32 * 1024, 8192},
    {"XzDKPool64K", 64 * 1024, 8192},   {"XzDKPool128K", 128 * 1024, 8192},
    {"XzDKPool256K", 256 * 1024, 8192}, {"XzDKPool512K", 512 * 1024, 8192},
    {"XzDKPool1MB", 1024 * 1024, 512},  {"XzDKPool3MB", 3 * 1024 * 1024, 512},
};
static_assert(std::size(kMemoryPoolClasses) == kNoClass);

std::array<std::atomic<uint32_t>, kPeerBdevSlots> peer_bdev_delay_ms{};

void SubmitPeerBdev(size_t slot, void (*submit)(void*), void* arg) {
  const auto delay = peer_bdev_delay_ms[slot].load(std::memory_order_relaxed);
  if (delay != 0) {
    struct DelayedIo {
      void (*submit)(void*);
      void* arg;
      spdk_poller* poller;
    };
    auto* io = new DelayedIo{submit, arg, nullptr};
    io->poller = spdk_poller_register(
        [](void* context) -> int {
          std::unique_ptr<DelayedIo> io(static_cast<DelayedIo*>(context));
          spdk_poller_unregister(&io->poller);
          io->submit(io->arg);
          return SPDK_POLLER_BUSY;
        },
        io, static_cast<uint64_t>(delay) * 1000);
    if (io->poller != nullptr) return;
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "cannot register test bdev delay");
    delete io;
  }
  submit(arg);
}

}  // namespace

void ConfigurePeerBdevDelay() {
  const char* ip = std::getenv("ELSM_TEST_DELAY_PEER_BDEV_IP");
  const char* ms = std::getenv("ELSM_TEST_DELAY_PEER_BDEV_MS");
  if (ip == nullptr || *ip == '\0' || ms == nullptr || *ms == '\0') return;
  const auto& cfg = my_config::g_xz_config;
  const auto& compute = cfg.GetComputeNodeIpList();
  const int slot =
      my_config::LastOctetAfterPrefix(ip, cfg.GetClusterIpPrefix());
  const char* end = ms + std::strlen(ms);
  uint32_t delay = 0;
  const auto parsed = std::from_chars(ms, end, delay);
  if (slot <= 0 || static_cast<size_t>(slot) >= peer_bdev_delay_ms.size() ||
      std::find(compute.begin(), compute.end(), ip) == compute.end() ||
      parsed.ec != std::errc{} || parsed.ptr != end || delay == 0 ||
      delay > 60000) {
    thread_safe_print::ThreadSafePrintLineToStdErr("invalid test bdev delay");
    return;
  }
  peer_bdev_delay_ms[slot].store(delay, std::memory_order_relaxed);
}

int GetLastOctetOf10101X() {
  const auto& prefix = my_config::g_xz_config.GetClusterIpPrefix();
  int octet = -1;
  if (!FindLocalIpv4([&](const char* ip) {
        octet = my_config::LastOctetAfterPrefix(ip, prefix);
        return octet >= 0;
      })) {
    perror("getifaddrs");
  }
  return octet;
}

constexpr int kXzClientCntEachClient = 1;
static std::atomic<uint64_t>& EndpointInstance(const std::string& node,
                                               int port) {
  static std::mutex mutex;
  static std::map<std::pair<std::string, int>, std::atomic<uint64_t>> instances;
  std::lock_guard<std::mutex> lock(mutex);
  return instances.try_emplace({node, port}, 0).first->second;
}

namespace {

using Clock = std::chrono::steady_clock;
std::mutex xzdk_instances_mu;
std::vector<XzDK*> xzdk_instances;
std::mutex retired_peers_mu;
std::unordered_set<std::string> retired_peers;

}  // namespace

struct CachedXzClient {
  XzDKClient client;
  std::atomic<uint64_t>* instance;
  uint64_t connected_instance;
};
static thread_local std::vector<
    std::map<std::string, std::map<int, CachedXzClient>>>
    xz_rpc_to_storage_node_list{kXzClientCntEachClient};
thread_local int which_client = 0;
XzDKClient* TryGetClient(const std::string& node, int port, XzDK* xzdk,
                         int* which_clientx, void* to_hash,
                         int connect_timeout_ms) {
  if (xz_rdma::XzSockWrapper::ServerUnreachable(node)) return nullptr;
  which_client = (which_client + 1) % kXzClientCntEachClient;
  int selected = which_client;
  if (to_hash != nullptr) {
    const auto hash = reinterpret_cast<uint64_t>(to_hash);
    selected =
        static_cast<uint32_t>(hash ^ (hash >> 32)) % kXzClientCntEachClient;
  }

  try {
    auto& ports = xz_rpc_to_storage_node_list[selected][node];
    auto it = ports.find(port);
    if (it != ports.end() &&
        it->second.instance->load() == it->second.connected_instance) {
      if (which_clientx != nullptr) *which_clientx = selected;
      return &it->second.client;
    }

    auto& instance = EndpointInstance(node, port);
    const auto current = instance.load();
    auto client = xzdk->ConnectTo(node, port, connect_timeout_ms);
    if (it == ports.end()) {
      it = ports
               .emplace(port,
                        CachedXzClient{std::move(client), &instance, current})
               .first;
    } else {
      it->second.client = std::move(client);
      it->second.connected_instance = current;
    }
    if (which_clientx != nullptr) *which_clientx = selected;
    return &it->second.client;
  } catch (const std::exception& e) {
    thread_safe_print::ThreadSafePrintLineToStdErr("XzDK connect ", node, ":",
                                                   port, ": ", e.what());
    return nullptr;
  }
}

XzDKClient* GetClient(const std::string& node, int port, XzDK* xzdk,
                      int* which_clientx, void* to_hash) {
  auto* client = TryGetClient(node, port, xzdk, which_clientx, to_hash);
  if (client == nullptr)
    throw std::runtime_error("XzDK connection unavailable: " + node);
  return client;
}

void DropClient(const std::string& node, int port, bool retired_only) {
  if (node.empty()) {
    return;
  }
  for (auto& by_node : xz_rpc_to_storage_node_list) {
    auto it = by_node.find(node);
    if (it == by_node.end()) {
      continue;
    }
    if (retired_only) {
      std::erase_if(it->second, [](const auto& entry) {
        return entry.second.client.Retired();
      });
    } else {
      it->second.erase(port);
    }
    if (it->second.empty()) {
      by_node.erase(it);
    }
  }
}

void DropUnreachableClients() {
  if (!xz_rdma::XzSockWrapper::AnyServerUnreachable()) {
    return;
  }
  for (auto& by_node : xz_rpc_to_storage_node_list) {
    for (auto it = by_node.begin(); it != by_node.end();) {
      if (xz_rdma::XzSockWrapper::ServerUnreachable(it->first)) {
        it = by_node.erase(it);
      } else {
        ++it;
      }
    }
  }
}

void DropClientOnCores(const std::string& node, int port,
                       const std::vector<int>& cores) {
  DropClient(node, port);
  for (int core : cores) {
    RunOnCoreSync(core, [&] { DropClient(node, port); });
  }
}

namespace {

// Compaction iterators register the parent once per unique dest IP.
// Shard by signal pointer so coalescer / copy Register still scale.
// One signal may map to several IPs; Unregister is still O(1) erase.
// Freeze FailNotify while holding that shard's lock.
constexpr int kXzdkIoWaitShards = 64;

struct XzdkIoWaitRec {
  std::unordered_set<std::string> ips;
  XzdkIoWaitKind kind{XzdkIoWaitKind::kGeneric};
};

struct XzdkIoWaitShard {
  std::mutex mu;
  std::unordered_map<my_signal::MySignal*, XzdkIoWaitRec> waits;
};

XzdkIoWaitShard g_xzdk_io_wait_shards[kXzdkIoWaitShards];

inline XzdkIoWaitShard& IoWaitShard(my_signal::MySignal* sg) {
  const auto k = reinterpret_cast<uintptr_t>(sg) >> 6;
  return g_xzdk_io_wait_shards[k % static_cast<unsigned>(kXzdkIoWaitShards)];
}

}  // namespace

void RegisterXzdkIoWait(const std::string& server_ip, my_signal::MySignal* sg,
                        XzdkIoWaitKind kind) {
  if (sg == nullptr || server_ip.empty()) {
    return;
  }
  auto& shard = IoWaitShard(sg);
  std::lock_guard<std::mutex> g(shard.mu);
  auto& rec = shard.waits[sg];
  rec.ips.insert(server_ip);
  rec.kind = kind;
}

void UnregisterXzdkIoWait(const std::string& /*server_ip*/,
                          my_signal::MySignal* sg) {
  if (sg == nullptr) {
    return;
  }
  auto& shard = IoWaitShard(sg);
  std::lock_guard<std::mutex> g(shard.mu);
  shard.waits.erase(sg);
}

std::size_t CountXzdkIoWaits() {
  std::size_t n = 0;
  for (int i = 0; i < kXzdkIoWaitShards; ++i) {
    auto& shard = g_xzdk_io_wait_shards[i];
    std::lock_guard<std::mutex> g(shard.mu);
    n += shard.waits.size();
  }
  return n;
}

namespace {

#ifdef ELSMTREE_HA_FA_TS
std::atomic<uint64_t> g_fa_cq_err_n{0};
std::atomic<uint64_t> g_fa_cq_err_first_ns{0};
std::atomic<uint64_t> g_fa_cq_err_last_ns{0};
std::atomic<int> g_fa_cq_err_first_logged{0};
#endif

}  // namespace

void ArmFaCqErrProbes() {
#ifdef ELSMTREE_HA_FA_TS
  g_fa_cq_err_n.store(0, std::memory_order_relaxed);
  g_fa_cq_err_first_ns.store(0, std::memory_order_relaxed);
  g_fa_cq_err_last_ns.store(0, std::memory_order_relaxed);
  g_fa_cq_err_first_logged.store(0, std::memory_order_relaxed);
#endif
}

void NoteFaCqError() {
#ifdef ELSMTREE_HA_FA_TS
  const uint64_t ns = thread_safe_print::FaRealtimeNs();
  const uint64_t n = g_fa_cq_err_n.fetch_add(1, std::memory_order_relaxed) + 1;
  g_fa_cq_err_last_ns.store(ns, std::memory_order_relaxed);
  uint64_t expected = 0;
  if (g_fa_cq_err_first_ns.compare_exchange_strong(expected, ns,
                                                   std::memory_order_relaxed)) {
    if (g_fa_cq_err_first_logged.exchange(1, std::memory_order_relaxed) == 0) {
      thread_safe_print::FaTs("cq_err_first", " n=", n);
    }
  }
#endif
}

void DumpFaCqErrSummary(const char* where) {
#ifdef ELSMTREE_HA_FA_TS
  thread_safe_print::FaTs(
      "cq_err_summary", " where=", where != nullptr ? where : "",
      " n=", g_fa_cq_err_n.load(std::memory_order_relaxed),
      " first_ns=", g_fa_cq_err_first_ns.load(std::memory_order_relaxed),
      " last_ns=", g_fa_cq_err_last_ns.load(std::memory_order_relaxed));
#else
  (void)where;
#endif
}

void FailXzdkIoWaitsToServer(const std::string& server_ip) {
  if (server_ip.empty()) {
    return;
  }
  std::size_t n = 0;
  for (int i = 0; i < kXzdkIoWaitShards; ++i) {
    auto& shard = g_xzdk_io_wait_shards[i];
    std::vector<my_signal::MySignal*> to_fail;
    std::lock_guard<std::mutex> g(shard.mu);
    for (auto it = shard.waits.begin(); it != shard.waits.end();) {
      if (it->second.ips.count(server_ip) != 0) {
        to_fail.push_back(it->first);
        it = shard.waits.erase(it);
      } else {
        ++it;
      }
    }
    // FailNotify while still holding the shard lock. Unregister in
    // ~DataBlockIteratorWithXzDk / ~XzdkBlockWriter takes the same lock
    // before deleting MySignal; releasing first lets Wait return and the
    // destructor free the object while this loop still has the raw pointer
    // (s8_24: subCom ~MySignal in tcmalloc after kill node3).
    for (auto* sg : to_fail) {
      if (sg != nullptr) {
        sg->FailNotify();
      }
    }
    n += to_fail.size();
  }
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover fail_xzdk waits ip=", server_ip, " n=", n);
  thread_safe_print::FaTs("fail_xzdk_waits", " ip=", server_ip, " n=", n);
}

void FailXzdkCompactionIoWaits() {
  std::unordered_set<std::string> retired;
  {
    std::lock_guard lock(retired_peers_mu);
    retired = retired_peers;
  }
  std::size_t n = 0;
  for (int i = 0; i < kXzdkIoWaitShards; ++i) {
    auto& shard = g_xzdk_io_wait_shards[i];
    std::vector<my_signal::MySignal*> to_fail;
    std::lock_guard<std::mutex> g(shard.mu);
    for (auto it = shard.waits.begin(); it != shard.waits.end();) {
      if (it->second.kind == XzdkIoWaitKind::kCompaction &&
          std::ranges::all_of(it->second.ips, [&](const auto& ip) {
            return retired.contains(ip);
          })) {
        to_fail.push_back(it->first);
        it = shard.waits.erase(it);
      } else {
        ++it;
      }
    }
    for (auto* sg : to_fail) {
      if (sg != nullptr) {
        sg->FailNotify();
      }
    }
    n += to_fail.size();
  }
  thread_safe_print::ThreadSafePrintLine(
      "storage_failover fail_xzdk compaction waits n=", n);
  thread_safe_print::FaTs("fail_xzdk_compaction_waits", " n=", n);
}

namespace {

using ReadRequestContext = ReadTaskContext::ReadRequestContext;

thread_local std::vector<std::map<std::string, spdk_bdev_desc*>>
    bdev_desc_map_list;
thread_local std::vector<std::map<std::string, spdk_io_channel*>>
    io_channel_map_list;
thread_local std::vector<std::unordered_set<std::string>>
    bdev_open_failed_on_core;

thread_local bool check_self_bdev = false;
thread_local std::string self_bdev{};

std::atomic<uint32_t> which_core = 0;

void EnsureSelfBdevNamed() {
  if (check_self_bdev) {
    return;
  }
  check_self_bdev = true;
  const auto octet = GetLastOctetOf10101X();
  const auto my_ip =
      my_config::g_xz_config.GetClusterIpPrefix() + std::to_string(octet);
  self_bdev = my_config::LocalBdevNameForIp(
      my_config::g_xz_config.GetStorageNodeIpMap(), my_ip, octet);
  thread_safe_print::ThreadSafePrintLine("self_bdev=", self_bdev,
                                         " ip=", my_ip);
  bdev_desc_map_list.resize(300);
  io_channel_map_list.resize(300);
  bdev_open_failed_on_core.resize(300);
}

// Open desc+io_channel on the reactor that will submit I/O. Must be per-core:
// setting check_self_bdev does not mean every reactor is already open.
bool OpenBdevOnCore(int spdk_core_id, const std::string& bdev_name,
                    spdk_bdev_desc** desc_out, spdk_io_channel** ch_out,
                    bool write = true) {
  if (spdk_core_id < 0 ||
      static_cast<size_t>(spdk_core_id) >= bdev_desc_map_list.size()) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "OpenBdevOnCore: invalid core ", spdk_core_id);
    return false;
  }
  if (static_cast<size_t>(spdk_core_id) < bdev_open_failed_on_core.size() &&
      bdev_open_failed_on_core[spdk_core_id].count(bdev_name) != 0) {
    return false;
  }
  auto& desc_slot = bdev_desc_map_list[spdk_core_id][bdev_name];
  auto& ch_slot = io_channel_map_list[spdk_core_id][bdev_name];
  if (desc_slot != nullptr && ch_slot != nullptr) {
    *desc_out = desc_slot;
    *ch_out = ch_slot;
    return true;
  }

  spdk_bdev_desc* descx = nullptr;
  spdk_io_channel* io_channelx = nullptr;
  int rc = 0;
  RunOnCoreSync(spdk_core_id, [&] {
    rc = spdk_bdev_open_ext_ignore_write_write_cf(
        bdev_name.c_str(), write,
        [](enum spdk_bdev_event_type, spdk_bdev*, void*) {}, nullptr, &descx);
    if (rc != 0) {
      thread_safe_print::FaTs("open_bdev_fail", " bdev=", bdev_name,
                              " core=", spdk_core_id, " rc=", rc,
                              " write=", write ? 1 : 0);
      return;
    }
    io_channelx = spdk_bdev_get_io_channel(descx);
    if (io_channelx == nullptr) {
      thread_safe_print::FaTs("open_bdev_ch_fail", " bdev=", bdev_name,
                              " core=", spdk_core_id, " write=", write ? 1 : 0);
      if (descx != nullptr) {
        spdk_bdev_close(descx);
        descx = nullptr;
      }
    }
  });
  if (descx == nullptr || io_channelx == nullptr) {
    if (static_cast<size_t>(spdk_core_id) < bdev_open_failed_on_core.size()) {
      bdev_open_failed_on_core[spdk_core_id].insert(bdev_name);
    }
    thread_safe_print::FaTs("open_bdev_fail", " bdev=", bdev_name,
                            " core=", spdk_core_id, " rc=", rc,
                            " write=", write ? 1 : 0,
                            " ch_null=", io_channelx == nullptr ? 1 : 0);
    return false;
  }
  desc_slot = descx;
  ch_slot = io_channelx;
  *desc_out = descx;
  *ch_out = io_channelx;
  return true;
}

void ReceiveRequestCompleteCallback(void* arg) {
  auto* received_data = static_cast<ReceivedData*>(arg);

  XzRpcRequestKind kind = XzRpcRequestKind::kUnknown;

  rte_memcpy(&kind, received_data->data, sizeof(XzRpcRequestKind));
  auto offset = sizeof(XzRpcRequestKind);

  switch (kind) {
    case XzRpcRequestKind::kReadBlocks: {
      TEST_NVMEOF_RW_BK_W(auto start_time =
                              std::chrono::high_resolution_clock::now();)

      struct ReadBlocksArg arg;
      auto* read_task_ptr = reinterpret_cast<ReadTask*>(
          (const_cast<char*>(received_data->data)) + sizeof(arg));

      arg.FromBuffer((void*)(received_data->data));

      {
        std::string return_to = my_config::g_xz_config.GetClusterIpPrefix() +
                                std::to_string(arg.who_am_i);
        if (arg.who_am_i <= 0 ||
            static_cast<size_t>(arg.who_am_i) >=
                read_task_context_list.size() ||
            received_data->peer_ip != return_to || arg.block_cnt == 0)
          return;
        int spdk_core_id = -1;
        XzDKClient* client = nullptr;
        uint64_t total_buffer_size = 0;
        XzDKClient::Memory m;
        spdk_bdev_desc* bdev_desc = nullptr;
        spdk_io_channel* io_channel = nullptr;

        const auto report_read_failure = [&] {
          std::vector<uint64_t> signal_addrs;
          signal_addrs.reserve(arg.block_cnt);
          for (uint64_t i = 0; i < arg.block_cnt; ++i) {
            signal_addrs.push_back(read_task_ptr[i].ret_signal_addr);
          }
          read_task_context_list[arg.who_am_i].RegisterReadRequestContext(
              new ReadRequestContext(ReadRequestContext::kIoFailedRequest,
                                     std::move(signal_addrs), return_to));
        };

        EnsureSelfBdevNamed();
        if (spdk_env::storage_node_spdk_reactor_cores.empty()) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "kReadBlocks: no SPDK reactor cores");
          report_read_failure();
          return;
        }
        spdk_core_id = spdk_env::storage_node_spdk_reactor_cores
            [which_core.fetch_add(1) %
             spdk_env::storage_node_spdk_reactor_cores.size()];
        if (!OpenBdevOnCore(spdk_core_id, self_bdev, &bdev_desc, &io_channel)) {
          report_read_failure();
          return;
        }

        auto* read_request_context = new ReadRequestContext(arg.block_cnt);
        read_request_context->SetLkey(arg.lkey);
        read_request_context->SetReturnTo(return_to);

        {
          for (int i = 0; i < arg.block_cnt; ++i) {
            total_buffer_size +=
                read_task_ptr[i].lba_cnt * spdk_env::kBytesPreLogicBlock;
          }

          client = TryGetClient(return_to,
                                my_config::g_xz_config.GetXzOtherSockPort(),
                                received_data->xz_dk, nullptr, nullptr, 50);
          if (client == nullptr) {
            delete read_request_context;
            report_read_failure();
            return;
          }

          m = received_data->xz_dk->AllocateMemory(total_buffer_size);
          // read_request_context->SetBuffer(m.data, total_buffer_size);
          // read_request_context->SetMr(m.GetMr());
          read_request_context->prefetch_buffer = m;
          assert(m.size > 0);
        }

        TEST_NVMEOF_RW_BK_W(
            auto end_time = std::chrono::high_resolution_clock::now();
            auto duration =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time)
                    .count();
            thread_safe_print::ThreadSafePrintLine("WT7", duration,
                                                   arg.block_cnt);)

        received_data->xz_dk->PeerBdev(arg.who_am_i)
            .reads.fetch_add(1, std::memory_order_relaxed);
        {
          std::vector<int> each_read_elem_size;
          std::vector<uint64_t> each_read_elem_remote_buffer;
          std::vector<uint64_t> each_read_elem_remote_signal_addr;
          each_read_elem_size.reserve(arg.block_cnt);
          each_read_elem_remote_buffer.reserve(arg.block_cnt);
          each_read_elem_remote_signal_addr.reserve(arg.block_cnt);

          uint64_t this_block_remote_buffer = arg.local_buffer_addr;
          uint64_t this_block_local_buffer = (uint64_t)m.data;  // NOLINT

          TEST_NVMEOF_RW_BK_W(read_request_context->start_time =
                                  std::chrono::high_resolution_clock::now();)

          for (int i = 0; i < arg.block_cnt; ++i) {
            auto& read_task = read_task_ptr[i];
            auto from_lba = read_task.lba_offset;

            auto lba_cnt = read_task.lba_cnt;
            each_read_elem_size.push_back(static_cast<int>(lba_cnt));
            each_read_elem_remote_buffer.push_back(this_block_remote_buffer);
            each_read_elem_remote_signal_addr.push_back(
                read_task.ret_signal_addr);

            int added = 0;
            int new_i = i;
            {
              uint64_t prev_buffer_take =
                  read_task.lba_cnt * spdk_env::kBytesPreLogicBlock;
              uint64_t tmp_remote_buffer = this_block_remote_buffer;

              const uint64_t max_read_once = UINT64_MAX;

              for (int j = i + 1; j < arg.block_cnt; ++j) {
                auto& tmp_read_task = read_task_ptr[j];
                tmp_remote_buffer += prev_buffer_take;
                if (from_lba + lba_cnt == tmp_read_task.lba_offset &&
                    (added + 1 < max_read_once)) {
                  lba_cnt += tmp_read_task.lba_cnt;
                  added++;

                  each_read_elem_size.push_back(
                      static_cast<int>(tmp_read_task.lba_cnt));
                  each_read_elem_remote_buffer.push_back(tmp_remote_buffer);
                  each_read_elem_remote_signal_addr.push_back(
                      tmp_read_task.ret_signal_addr);

                  new_i = j;

                  prev_buffer_take =
                      tmp_read_task.lba_cnt * spdk_env::kBytesPreLogicBlock;
                } else {
                  break;
                }
              }
            }

            struct ReadTask1 {
              uint64_t from_lba = 0;
              uint64_t lba_cnt = 0;
              void* buffer = nullptr;
              spdk_bdev_desc* bdev_desc = nullptr;
              spdk_io_channel* io_channel = nullptr;
              ReadRequestContext* context = nullptr;
              int peer_slot = 0;
              int first_segment = 0;
              int flag_cnt = 1;
              void Finish(ReadRequestContext::ReadState state) {
                context->CompleteSegments(first_segment, flag_cnt, state);
                delete this;
              }
              TEST_NVMEOF_RW_BK_W(
                  std::chrono::high_resolution_clock::time_point start_time;)
            };

            auto* read_task1 = new ReadTask1{
                .from_lba = from_lba,
                .lba_cnt = lba_cnt,
                .buffer = (void*)this_block_local_buffer,
                .bdev_desc = bdev_desc,
                .io_channel = io_channel,
                .context = read_request_context,
                .peer_slot = arg.who_am_i,
                .first_segment = i,
                .flag_cnt = added + 1
#ifdef TEST_NVMEOF_RW_BREAKDOWN
                ,
                .start_time = std::chrono::high_resolution_clock::now()
#endif
            };

            auto this_read_len = lba_cnt * spdk_env::kBytesPreLogicBlock;
            this_block_local_buffer += this_read_len;
            this_block_remote_buffer += this_read_len;

            i = new_i;

            static constexpr auto submit_read = [](void* arg) {
              auto* read_task1 = static_cast<ReadTask1*>(arg);
              if (read_task1->bdev_desc == nullptr ||
                  read_task1->io_channel == nullptr) {
                thread_safe_print::ThreadSafePrintLineToStdErr(
                    "spdk_bdev_read_blocks skipped: null desc or io_channel");
                read_task1->Finish(ReadRequestContext::kReadFailed);
                return;
              }

              const int rc = spdk_bdev_read_blocks(
                  read_task1->bdev_desc, read_task1->io_channel,
                  read_task1->buffer, read_task1->from_lba, read_task1->lba_cnt,
                  [](struct spdk_bdev_io* bdev_io, bool success, void* arg) {
                    auto* read_task1 = static_cast<ReadTask1*>(arg);
                    if (!success) {
                      thread_safe_print::ThreadSafePrintLineToStdErr(
                          "Failed to read blocks x1");
                    } else {
                      TEST_NVMEOF_RW_BK_W(
                          auto end_time =
                              std::chrono::high_resolution_clock::now();
                          auto duration = std::chrono::duration_cast<
                                              std::chrono::microseconds>(
                                              end_time - read_task1->start_time)
                                              .count();
                          thread_safe_print::ThreadSafePrintLine(
                              "WT8", duration,
                              (read_task1->lba_cnt * kBytesPreLogicBlock +
                               kBytesPreDataBlock - 1) /
                                  kBytesPreDataBlock);)
                    }
                    spdk_bdev_free_io(bdev_io);
                    read_task1->Finish(success
                                           ? ReadRequestContext::kReadOk
                                           : ReadRequestContext::kReadFailed);
                  },
                  read_task1);
              if (rc != 0) {
                thread_safe_print::ThreadSafePrintLineToStdErr(
                    "spdk_bdev_read_blocks submission failed: ", rc);
                read_task1->Finish(ReadRequestContext::kReadFailed);
              }
            };
            SendRequestToCore(
                spdk_core_id,
                [](void* arg) {
                  const auto* task = static_cast<ReadTask1*>(arg);
                  SubmitPeerBdev(task->peer_slot, submit_read, arg);
                },
                read_task1);
          }

          read_request_context->SetEachReadElemSize(
              std::move(each_read_elem_size));
          read_request_context->SetEachReadElemRemoteBuffer(
              std::move(each_read_elem_remote_buffer));
          read_request_context->SetEachReadElemRemoteSignalAddr(
              std::move(each_read_elem_remote_signal_addr));
        }

        read_task_context_list[arg.who_am_i].RegisterReadRequestContext(
            read_request_context);
      }

      break;
    }
    case XzRpcRequestKind::kIoFailed: {
      const auto& config = my_config::g_xz_config;
      const auto& compute_ips = config.GetComputeNodeIpList();
      const auto self_ip =
          config.GetClusterIpPrefix() + std::to_string(spdk_env::GetWhoAmI());
      if (std::find(compute_ips.begin(), compute_ips.end(), self_ip) ==
          compute_ips.end()) {
        break;
      }

      IoFailedArg arg;
      arg.FromBuffer(const_cast<char*>(received_data->data));
      if (arg.signal_cnt >
          (kEachReceiveBufferSize - sizeof(arg)) / sizeof(uint64_t)) {
        break;
      }
      const auto* signal_addrs = received_data->data + sizeof(arg);
      for (uint64_t i = 0; i < arg.signal_cnt; ++i) {
        uint64_t signal_addr;
        rte_memcpy(&signal_addr, signal_addrs + i * sizeof(signal_addr),
                   sizeof(signal_addr));
        reinterpret_cast<my_signal::MySignal*>(signal_addr)->FailNotify();
      }
      break;
    }
    case XzRpcRequestKind::kReadBlocksPrepareOk: {
      ReadBlocksPrepareOkArg arg;
      arg.FromBuffer((void*)(received_data->data));
      auto* signal_addrs = (uint64_t*)(received_data->data + sizeof(arg));

      std::vector<uint64_t> mysignals;
      mysignals.reserve(arg.read_ok_block_cnt);
      for (uint64_t i = 0; i < arg.read_ok_block_cnt; ++i) {
        mysignals.push_back(signal_addrs[i]);
      }
      auto total_size = arg.read_ok_block_cnt + arg.write_ok_block_cnt;

      if (arg.write_ok_block_cnt > 0) {
        for (uint64_t i = arg.read_ok_block_cnt; i < total_size; ++i) {
          ((my_signal::MySignal*)signal_addrs[i])->Notify();
          TEST_OP_W_BK_W(
              auto current_time = std::chrono::high_resolution_clock::now();
              auto duration =
                  std::chrono::duration_cast<std::chrono::microseconds>(
                      current_time -
                      ((my_signal::MySignal*)signal_addrs[i])->tpx)
                      .count();
              thread_safe_print::ThreadSafePrintLine("OT4", duration);)
        }
      }

      TEST_OP_W_BK_W(thread_safe_print::ThreadSafePrintLine(
                         "OT5", arg.read_ok_block_cnt, arg.write_ok_block_cnt);)

      if (arg.read_ok_block_cnt > 0) {
        std::string read_from = my_config::g_xz_config.GetClusterIpPrefix() +
                                std::to_string(arg.who_am_i);
        auto* client = TryGetClient(
            read_from, my_config::g_xz_config.GetXzOtherSockPort(),
            received_data->xz_dk, nullptr,
            reinterpret_cast<void*>(static_cast<uint64_t>(arg.remote_lkey)),
            50);
        if (client == nullptr) {
          for (const auto signal : mysignals) {
            reinterpret_cast<my_signal::MySignal*>(signal)->FailNotify();
          }
          return;
        }

        XzDKClient::Memory m;
        m.data = (char*)arg.remote_buffer_addr;
        m.lkey = arg.remote_lkey;
        m.size = arg.buffer_len;

        struct RdmaReadArg {
          std::vector<uint64_t> mysignals;
          std::vector<XzIbvRdmaReadRequestWrap> requests;
        };
        auto* argr = new RdmaReadArg{
            .mysignals = std::move(mysignals),
            .requests = std::vector<XzIbvRdmaReadRequestWrap>(),
        };

        TEST_NVMEOF_RW_BK_W(
            bool first = true;
            auto current_time = std::chrono::high_resolution_clock::now();
            for (const auto& sg : argr->mysignals) {
              auto* sgg = (my_signal::MySignal*)sg;
              if (first) {
                if (sgg->tp.time_since_epoch().count() == 0) {
                } else {
                  thread_safe_print::ThreadSafePrintLine(
                      "WT4",
                      std::chrono::duration_cast<std::chrono::microseconds>(
                          current_time - sgg->tp)
                          .count(),
                      arg.read_ok_block_cnt);
                  first = false;
                }
              }
              sgg->tp1 = std::chrono::high_resolution_clock::now();
            } if (first){
                // thread_safe_print::ThreadSafePrintLine("WT4-error");
            })

        TEST_NVMEOF_RW_BK_W(auto start_time =
                                std::chrono::high_resolution_clock::now();)

        auto r = spdk_env::XzDKClient::BuildOneRdmaReadRequest(
            m, arg.local_buffer_addr, arg.buffer_len, arg.local_rkey,
            [](void* arg) {
              auto* rdma_read_arg = static_cast<RdmaReadArg*>(arg);
              TEST_NVMEOF_RW_BK_W(bool first = true;)
              for (auto& signal : rdma_read_arg->mysignals) {
                TEST_NVMEOF_RW_BK_W(if (first) {
                  first = false;
                  auto current_time = std::chrono::high_resolution_clock::now();
                  auto* sgg = (my_signal::MySignal*)signal;
                  thread_safe_print::ThreadSafePrintLine(
                      "WT6",
                      std::chrono::duration_cast<std::chrono::microseconds>(
                          current_time - sgg->tp1)
                          .count(),
                      rdma_read_arg->mysignals.size());
                })

                ((my_signal::MySignal*)signal)->Notify();
              }
              delete rdma_read_arg;
            },
            argr,
            [](void* arg, ibv_wc_status) {
              auto* rdma_read_arg = static_cast<RdmaReadArg*>(arg);
              for (auto signal : rdma_read_arg->mysignals) {
                reinterpret_cast<my_signal::MySignal*>(signal)->FailNotify();
              }
              delete rdma_read_arg;
            });

        argr->requests.emplace_back(std::move(r));
        client->SendRequest(argr->requests);

        TEST_NVMEOF_RW_BK_W(
            auto end_time = std::chrono::high_resolution_clock::now();
            thread_safe_print::ThreadSafePrintLine(
                "WT5",
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time)
                    .count(),
                arg.read_ok_block_cnt);)
      }
      break;
    }
    case XzRpcRequestKind::kMayIFreeBuffer: {
      uint64_t remote_arg_addr = 0;
      uint32_t remote_lkey = 0;

      offset += sizeof(int);
      rte_memcpy(&remote_arg_addr, received_data->data + offset,
                 sizeof(uint64_t));
      offset += sizeof(uint64_t);
      rte_memcpy(&remote_lkey, received_data->data + offset, sizeof(uint32_t));
      offset += sizeof(uint32_t);

      const std::string& peer = received_data->peer_ip;
      if (!SendFreeBuffer(received_data->xz_dk, peer, remote_arg_addr,
                          remote_lkey)) {
        read_task_context_list.front().RegisterReadRequestContext(
            new ReadRequestContext(peer, remote_arg_addr, remote_lkey));
      }
      break;
    }
    case XzRpcRequestKind::kFreeBuffer: {
      uint64_t token = 0;
      rte_memcpy(&token, received_data->data + offset, sizeof(token));
      prefetch_ledger.ReleaseByToken(token, received_data->peer_ip);

      break;
    }
    case spdk_env::XzRpcRequestKind::kWriteBlocks: {
      TEST_OP_W_BK_W(auto start_time =
                         std::chrono::high_resolution_clock::now();)

      WriteBlocksArg arg;
      arg.FromBuffer((void*)(received_data->data));

      auto* write_task_ptr = reinterpret_cast<WriteTask*>(
          (const_cast<char*>(received_data->data)) + sizeof(arg));

      auto task_cnt = arg.block_cnt;
      std::vector<uint64_t> ret_signal_addr_list;
      ret_signal_addr_list.reserve(task_cnt);

      std::string write_from = my_config::g_xz_config.GetClusterIpPrefix() +
                               std::to_string(arg.who_am_i);

      if (arg.who_am_i <= 0 ||
          static_cast<size_t>(arg.who_am_i) >= read_task_context_list.size() ||
          received_data->peer_ip != write_from || task_cnt == 0)
        return;

      auto* client =
          TryGetClient(write_from, my_config::g_xz_config.GetXzOtherSockPort(),
                       received_data->xz_dk, nullptr, nullptr, 50);
      if (client == nullptr) {
        if (!xz_rdma::XzSockWrapper::ServerUnreachable(write_from)) {
          for (uint64_t i = 0; i < task_cnt; ++i) {
            const uint64_t signal = write_task_ptr[i].ret_signal_addr;
            if (signal != 0) ret_signal_addr_list.push_back(signal);
          }
          read_task_context_list[arg.who_am_i].RegisterReadRequestContext(
              new ReadRequestContext(ReadRequestContext::kIoFailedRequest,
                                     std::move(ret_signal_addr_list),
                                     write_from));
        }
        return;
      }
      uint64_t total_buffer_size = 0;

      XzDKClient::Memory m;

      std::vector<uint64_t> to_write_bytes_aligned_list;
      to_write_bytes_aligned_list.reserve(task_cnt);

      {
        for (int i = 0; i < task_cnt; ++i) {
          ret_signal_addr_list.push_back(write_task_ptr[i].ret_signal_addr);
          auto to_write_bytes = write_task_ptr[i].to_write_bytes;
          auto to_write_bytes_aligned =
              ((to_write_bytes + spdk_env::kBytesPreLogicBlock - 1) /
               spdk_env::kBytesPreLogicBlock) *
              spdk_env::kBytesPreLogicBlock;
          to_write_bytes_aligned_list.push_back(to_write_bytes_aligned);
          total_buffer_size += to_write_bytes_aligned;
        }
        std::vector<uint64_t> uniq_signals;
        uniq_signals.reserve(ret_signal_addr_list.size());
        for (uint64_t addr : ret_signal_addr_list) {
          if (addr == 0) {
            continue;
          }
          if (std::find(uniq_signals.begin(), uniq_signals.end(), addr) ==
              uniq_signals.end()) {
            uniq_signals.push_back(addr);
          }
        }
        ret_signal_addr_list.swap(uniq_signals);
        m = received_data->xz_dk->AllocateMemory(total_buffer_size);
      }

      struct LocalBufferHolder {
        XzDKClient::Memory m;
        std::atomic<uint64_t> left_work_cnt;
        std::atomic<bool> has_error{false};
        XzDK* xzdk;
        std::vector<XzIbvRdmaReadRequestWrap> read_requests;

        int return_target_node;
        std::vector<uint64_t> return_signal_addr_list;
        ReadTaskContext* read_task_context;

        void MarkError() { has_error.store(true, std::memory_order_release); }

        void FreeOnce() {
          auto v = left_work_cnt.fetch_sub(1);
          if (v == 1) {
            xzdk->FreeMemory(m);
            const auto kind = has_error.load(std::memory_order_acquire)
                                  ? ReadRequestContext::kIoFailedRequest
                                  : ReadRequestContext::kWriteOkRequest;
            auto* request_context = new ReadRequestContext(
                kind, std::move(return_signal_addr_list),
                my_config::g_xz_config.GetClusterIpPrefix() +
                    std::to_string(return_target_node));
            TEST_OP_W_BK_W(request_context->start_time =
                               std::chrono::high_resolution_clock::now();)
            // Register publishes to XzR Process(), which may pop+delete
            // immediately. Any field write after this is a UAF.
            read_task_context->RegisterReadRequestContext(request_context);

            auto& inflight = xzdk->PeerBdev(return_target_node);
            delete this;
            inflight.writes.fetch_sub(1, std::memory_order_release);
          }
        }
      };
      auto* local_buffer_holder = new LocalBufferHolder{
          .m = m,
          .left_work_cnt = task_cnt + 1,
          .xzdk = received_data->xz_dk,
          .return_target_node = arg.who_am_i,
          .return_signal_addr_list = std::move(ret_signal_addr_list),
          .read_task_context = &read_task_context_list[arg.who_am_i],
      };

      uint64_t processed_data = 0;
      for (int i = 0; i < task_cnt; ++i) {
        auto& write_task = write_task_ptr[i];
        auto lba = write_task.lba_offset;
        auto to_write_bytes = write_task.to_write_bytes;
        auto remote_buffer_addr = write_task.remote_buffer_addr;
        auto rkey = write_task.remote_buffer_rkey;
        auto ret_signal_addr = write_task.ret_signal_addr;
        auto to_write_bytes_aligned = to_write_bytes_aligned_list[i];

        auto tmp_m = m;
        tmp_m.data += processed_data;
        processed_data += to_write_bytes_aligned;

        TEST_OP_W_BK_W(
            auto current_time = std::chrono::high_resolution_clock::now();
            thread_safe_print::ThreadSafePrintLine(
                "OT6",
                std::chrono::duration_cast<std::chrono::microseconds>(
                    current_time - start_time)
                    .count(),
                (to_write_bytes_aligned + kBytesPreDataBlock - 1) /
                    kBytesPreDataBlock);)

        struct AfterReadTask {
          uint64_t lba;
          uint64_t lba_cnt;
          uint64_t local_buffer_addr;
          LocalBufferHolder* local_buffer_holder;
          TEST_OP_W_BK_W(
              std::chrono::high_resolution_clock::time_point start_time;)
        };
        auto* argfr = new AfterReadTask{
            .lba = lba,
            .lba_cnt = to_write_bytes_aligned / spdk_env::kBytesPreLogicBlock,
            .local_buffer_addr = (uint64_t)tmp_m.data,
            .local_buffer_holder = local_buffer_holder
#ifdef TEST_OP_W_BREAKDOWN
            ,
            .start_time = std::chrono::high_resolution_clock::now()
#endif
        };

        auto r = spdk_env::XzDKClient::BuildOneRdmaReadRequest(
            tmp_m, remote_buffer_addr, to_write_bytes, rkey,
            [](void* arg) {
              auto* after_read_task = static_cast<AfterReadTask*>(arg);

              TEST_OP_W_BK_W(
                  auto end_time = std::chrono::high_resolution_clock::now();
                  auto duration =
                      std::chrono::duration_cast<std::chrono::microseconds>(
                          end_time - after_read_task->start_time)
                          .count();
                  thread_safe_print::ThreadSafePrintLine(
                      "OT7", duration,
                      (after_read_task->lba_cnt * kBytesPreLogicBlock +
                       kBytesPreDataBlock - 1) /
                          kBytesPreDataBlock);)

              {
                auto lba = after_read_task->lba;
                auto lba_cnt = after_read_task->lba_cnt;
                auto local_buffer_addr = after_read_task->local_buffer_addr;

                EnsureSelfBdevNamed();
                if (spdk_env::storage_node_spdk_reactor_cores.empty()) {
                  thread_safe_print::ThreadSafePrintLineToStdErr(
                      "kWriteBlocks: no SPDK reactor cores");
                  after_read_task->local_buffer_holder->MarkError();
                  after_read_task->local_buffer_holder->FreeOnce();
                } else {
                  int spdk_core_id = spdk_env::storage_node_spdk_reactor_cores
                      [which_core.fetch_add(1) %
                       spdk_env::storage_node_spdk_reactor_cores.size()];
                  spdk_bdev_desc* dev_desc = nullptr;
                  spdk_io_channel* io_channel = nullptr;
                  if (!OpenBdevOnCore(spdk_core_id, self_bdev, &dev_desc,
                                      &io_channel)) {
                    after_read_task->local_buffer_holder->MarkError();
                    after_read_task->local_buffer_holder->FreeOnce();
                  } else {
                    struct WriteTask1 {
                      uint64_t lba;
                      uint64_t lba_cnt;
                      void* buffer;
                      spdk_bdev_desc* bdev_desc;
                      spdk_io_channel* io_channel;
                      LocalBufferHolder* local_buffer_holder;
                      TEST_OP_W_BK_W(
                          std::chrono::high_resolution_clock::time_point
                              start_time;)
                    };

                    auto* write_task1 = new WriteTask1{
                        .lba = lba,
                        .lba_cnt = lba_cnt,
                        .buffer = (void*)local_buffer_addr,
                        .bdev_desc = dev_desc,
                        .io_channel = io_channel,
                        .local_buffer_holder =
                            after_read_task->local_buffer_holder
#ifdef TEST_OP_W_BREAKDOWN
                        ,
                        .start_time = std::chrono::high_resolution_clock::now()
#endif
                    };

                    static constexpr auto submit_write = [](void* arg) {
                      auto* write_task1 = static_cast<WriteTask1*>(arg);
                      if (write_task1->bdev_desc == nullptr ||
                          write_task1->io_channel == nullptr) {
                        thread_safe_print::ThreadSafePrintLineToStdErr(
                            "spdk_bdev_write_blocks skipped: null desc or "
                            "io_channel");
                        write_task1->local_buffer_holder->MarkError();
                        write_task1->local_buffer_holder->FreeOnce();
                        delete write_task1;
                        return;
                      }

                      const int rc = spdk_bdev_write_blocks(
                          write_task1->bdev_desc, write_task1->io_channel,
                          write_task1->buffer, write_task1->lba,
                          write_task1->lba_cnt,
                          [](struct spdk_bdev_io* bdev_io, bool success,
                             void* arg) {
                            auto* write_task1 = static_cast<WriteTask1*>(arg);

                            TEST_OP_W_BK_W(
                                auto end_time =
                                    std::chrono::high_resolution_clock::now();
                                auto duration =
                                    std::chrono::duration_cast<
                                        std::chrono::microseconds>(
                                        end_time - write_task1->start_time)
                                        .count();
                                thread_safe_print::ThreadSafePrintLine(
                                    "OT8", duration,
                                    (write_task1->lba_cnt *
                                         kBytesPreLogicBlock +
                                     kBytesPreDataBlock - 1) /
                                        kBytesPreDataBlock);)

                            if (!success) {
                              thread_safe_print::ThreadSafePrintLineToStdErr(
                                  "Failed to write blocks x1");
                              write_task1->local_buffer_holder->MarkError();
                            }

                            spdk_bdev_free_io(bdev_io);
                            write_task1->local_buffer_holder->FreeOnce();
                            delete write_task1;
                          },
                          write_task1);
                      if (rc != 0) {
                        thread_safe_print::ThreadSafePrintLineToStdErr(
                            "spdk_bdev_write_blocks submission failed: ", rc);
                        write_task1->local_buffer_holder->MarkError();
                        write_task1->local_buffer_holder->FreeOnce();
                        delete write_task1;
                      }
                    };
                    SendRequestToCore(
                        spdk_core_id,
                        [](void* arg) {
                          const auto* task = static_cast<WriteTask1*>(arg);
                          SubmitPeerBdev(
                              task->local_buffer_holder->return_target_node,
                              submit_write, arg);
                        },
                        write_task1);
                  }
                }
              }

              delete after_read_task;
            },
            argfr,
            [](void* arg, ibv_wc_status) {
              auto* after_read_task = static_cast<AfterReadTask*>(arg);
              after_read_task->local_buffer_holder->MarkError();
              after_read_task->local_buffer_holder->FreeOnce();
              delete after_read_task;
            });

        local_buffer_holder->read_requests.emplace_back(std::move(r));
      }
      received_data->xz_dk->PeerBdev(arg.who_am_i)
          .writes.fetch_add(1, std::memory_order_relaxed);
      client->SendRequest(local_buffer_holder->read_requests);
      local_buffer_holder->FreeOnce();
      break;
    }
    default:
      thread_safe_print::ThreadSafePrintLine("Received unknown request kind: ",
                                             static_cast<int>(kind));
      break;
  }
}

}  // namespace

struct XzAttribute {
  uint64_t instance = 0;
  int return_port = 0;
  ibv_port_attr port_attr{};
  ibv_gid gid{};
  uint32_t queue_pair_num = 0;
  uint32_t package_sequence_number = 0;
};

struct BufItem {
  void* buf;
  struct ibv_mr* mr;
};

FreeMemLedger prefetch_ledger;

void FreeMemLedger::Entry::Release() {
  if (mem.data != nullptr) xzdk->FreeMemory(mem);
}

uint64_t FreeMemLedger::Register(const std::string& peer_ip,
                                 XzDKClient::Memory mem, XzDK* xzdk) {
  std::lock_guard lock(mu_);
  const uint64_t token = next_token_++;
  entries_.emplace(token, Entry{peer_ip, mem, xzdk});
  return token;
}

bool FreeMemLedger::ReleaseByToken(uint64_t token, const std::string& peer_ip) {
  decltype(entries_)::node_type entry;
  {
    std::lock_guard lock(mu_);
    const auto it = entries_.find(token);
    if (it == entries_.end() || it->second.peer_ip != peer_ip) {
      return false;
    }
    entry = entries_.extract(it);
  }
  entry.mapped().Release();
  return true;
}

size_t FreeMemLedger::SweepPeer(const std::string& peer_ip) {
  std::lock_guard lock(mu_);
  size_t count = 0;
  for (auto it = entries_.begin(); it != entries_.end();) {
    if (it->second.peer_ip == peer_ip) {
      it->second.Release();
      it = entries_.erase(it);
      ++count;
    } else {
      ++it;
    }
  }
  return count;
}

void XzDK::WaitIfRetiring() {
  if (retiring_count_.load(std::memory_order_acquire) == 0) return;
  std::unique_lock lock(retirement_wait_mu_);
  retirement_done_.wait(lock, [this] {
    return retiring_count_.load(std::memory_order_acquire) == 0;
  });
}

bool PeerBdevInflight::WaitUntil(
    std::chrono::steady_clock::time_point deadline) const {
  while (writes.load(std::memory_order_acquire) != 0 ||
         reads.load(std::memory_order_acquire) != 0) {
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

void XzDK::ReadmitStoragePeer(const std::string& ip, int port) {
  std::lock_guard lock(xzdk_instances_mu);
  std::lock_guard retired_lock(retired_peers_mu);
  if (retired_peers.erase(ip)) {
    EndpointInstance(ip, port).fetch_add(1);
  }
  xz_rdma::XzSockWrapper::ClearServerUnreachable(ip);
}

bool XzDK::RetireProcessPeers(const std::vector<std::string>& peer_ips) {
  std::lock_guard lock(xzdk_instances_mu);
  if (xzdk_instances.empty()) {
    std::lock_guard retired_lock(retired_peers_mu);
    for (const auto& ip : peer_ips) {
      xz_rdma::XzSockWrapper::MarkServerUnreachable(ip);
      retired_peers.insert(ip);
    }
    return false;
  }
  bool ok = true;
  for (auto* xzdk : xzdk_instances) ok = xzdk->RetirePeers(peer_ips) && ok;
  return ok;
}

bool XzDK::RetirePeers(const std::vector<std::string>& peer_ips) {
  if (peer_ips.empty()) return true;
  std::lock_guard lock(retire_mu_);
  return RetirePeersLocked(peer_ips, false);
}

bool XzDK::RetireComputePeer(uint32_t id, uint64_t boot,
                             const std::string& ip) {
  const auto& config = my_config::g_xz_config;
  const auto peers = BuildProxyIpMap(config.GetComputeNodeIds(),
                                     config.GetComputeNodeIpList());
  const auto* peer = ComputeFencePeer(peers, id, boot);
  if (!peer || *peer != ip) return false;
  std::lock_guard lock(retire_mu_);
  if (xz_rdma::XzSockWrapper::ComputeBootDrained(ip, boot)) return true;
  return RetirePeersLocked({ip}, false, boot);
}

bool XzDK::RetirePeersLocked(const std::vector<std::string>& peer_ips,
                             bool shutdown, uint64_t compute_boot,
                             uint64_t keep_instance) {
  using Clock = std::chrono::steady_clock;
  const auto qp_deadline = Clock::now() + std::chrono::seconds(5);
  std::vector<size_t> slots;
  for (const auto& ip : peer_ips) {
    const int slot = my_config::LastOctetAfterPrefix(
        ip, my_config::g_xz_config.GetClusterIpPrefix());
    if (slot >= 0 && static_cast<size_t>(slot) < peer_bdev_.size()) {
      slots.push_back(slot);
    }
  }
  std::vector<std::shared_ptr<XzRpcQpState>> retiring;
  {
    std::lock_guard lock(peer_qps_mu_);
    if (keep_instance &&
        !xz_rdma::XzSockWrapper::AdmitPeer(peer_ips.front(), keep_instance)) {
      return false;
    }
    for (const auto& state : peer_qps_) {
      if (XzRpcWorkerRetirePeers::Matches(*state, peer_ips, keep_instance)) {
        retiring.push_back(state);
      } else if (keep_instance && state->peer_ip == peer_ips.front()) {
        // The slot and prefetch ledger are IP-wide. Preserve surviving QPs.
        slots.clear();
      }
    }
    if (keep_instance && retiring.empty()) return true;
    retiring_count_.fetch_add(1, std::memory_order_release);
    for (const auto slot : slots) {
      peer_bdev_[slot].qp_draining.store(true, std::memory_order_release);
    }
    if (compute_boot) {
      xz_rdma::XzSockWrapper::BeginComputeDrain(peer_ips.front(), compute_boot);
    } else if (!shutdown && !keep_instance) {
      for (const auto& ip : peer_ips)
        xz_rdma::XzSockWrapper::MarkServerUnreachable(ip);
    }
    for (const auto& state : retiring) state->retired.store(true);
  }
  bool all_ok = true;
  for (const auto& state : retiring) {
    while (state->active_posters.load() != 0 && Clock::now() < qp_deadline) {
      std::this_thread::yield();
    }
    all_ok = (state->active_posters.load() == 0) && all_ok;
  }
  if (all_ok) {
    // IP-wide cancellation would fail live sends. The retry worker already
    // checks retired on each attempt, including queued sends.
    if (!keep_instance) {
      for (const auto& ip : peer_ips) DrainRetiredPeer(ip);
    }
    std::vector<std::future<bool>> completions;
    for (auto& queue : worker_requests_list_) {
      auto command = std::make_unique<XzRpcWorkerRetirePeers>(
          peer_ips, qp_deadline, keep_instance);
      completions.push_back(command->done.get_future());
      queue->AddWorkRequest(command.release());
    }
    for (auto& done : completions) {
      all_ok = (done.wait_until(qp_deadline) == std::future_status::ready &&
                done.get()) &&
               all_ok;
    }
  }
  if (all_ok) {
    {
      std::lock_guard lock(peer_qps_mu_);
      std::erase_if(peer_qps_, [&](const auto& state) {
        return std::find(retiring.begin(), retiring.end(), state) !=
               retiring.end();
      });
    }
    for (const auto slot : slots) {
      peer_bdev_[slot].qp_draining.store(false, std::memory_order_release);
    }
    const auto dma_deadline = Clock::now() + std::chrono::seconds(10);
    for (const auto slot : slots) {
      all_ok = peer_bdev_[slot].WaitUntil(dma_deadline) && all_ok;
    }
    if (all_ok && keep_instance) {
      std::lock_guard lock(peer_qps_mu_);
      const auto& ip = peer_ips.front();
      if (std::none_of(
              peer_qps_.begin(), peer_qps_.end(),
              [&](const auto& state) { return state->peer_ip == ip; })) {
        prefetch_ledger.SweepPeer(ip);
      }
    } else if (all_ok) {
      for (const auto& ip : peer_ips) prefetch_ledger.SweepPeer(ip);
    }
  }
  if (compute_boot) {
    if (all_ok)
      xz_rdma::XzSockWrapper::FinishComputeDrain(peer_ips.front(),
                                                 compute_boot);
  } else if (!shutdown && !keep_instance) {
    std::lock_guard lock(retired_peers_mu);
    retired_peers.insert(peer_ips.begin(), peer_ips.end());
  }
  {
    std::lock_guard lock(retirement_wait_mu_);
    retiring_count_.fetch_sub(1, std::memory_order_release);
  }
  retirement_done_.notify_all();
  return all_ok;
}

XzDK::~XzDK() {
  stopping_listener_.store(true);
  listener_.StopAccepting();
  sock_connect_thread_.join();
  {
    std::lock_guard process_lock(xzdk_instances_mu);
    std::lock_guard retire_lock(retire_mu_);
    std::vector<std::string> peers;
    {
      std::lock_guard lock(peer_qps_mu_);
      for (const auto& state : peer_qps_) {
        if (std::find(peers.begin(), peers.end(), state->peer_ip) ==
            peers.end()) {
          peers.push_back(state->peer_ip);
        }
      }
    }
    if (!peers.empty()) RetirePeersLocked(peers, true);
    std::erase(xzdk_instances, this);
  }
  XzRpcWorkerBye bye_worker;
  for (auto& queue : worker_requests_list_) {
    queue->AddWorkRequest(&bye_worker);
  }
  for (auto& thread : while_threads_) {
    if (thread->joinable()) {
      thread->join();
      thread.reset();
    } else {
      thread.reset();
    }
  }

  worker_requests_list_.clear();

  for (auto* pool : memory_pools_) {
    if (!pool) continue;
    spdk_mempool_obj_iter(
        pool,
        [](spdk_mempool*, void*, void* obj, unsigned) {
          auto* item = static_cast<BufItem*>(obj);
          if (ibv_dereg_mr(item->mr) != 0) {
            std::perror("XzDK ibv_dereg_mr");
            return;
          }
          spdk_dma_free(item->buf);
        },
        nullptr);
    spdk_mempool_free(pool);
  }

  if (pd_ != nullptr) {
    ibv_dealloc_pd(pd_);
    pd_ = nullptr;
  }
  if (ibv_device_context_ != nullptr) {
    ibv_close_device(ibv_device_context_);
    ibv_device_context_ = nullptr;
  }
  if (ibv_devices_ != nullptr) {
    ibv_free_device_list(ibv_devices_);
    ibv_devices_ = nullptr;
  }
}

static spdk_mempool* CreatePoolAndRegister(struct ibv_pd* pd, const char* name,
                                           size_t buf_size, size_t count,
                                           int socket, int mr_access_flags) {
  spdk_mempool* mp =
      spdk_mempool_create(name, count, sizeof(BufItem), 64, socket);
  if (!mp) return nullptr;

  std::vector<void*> allocated_buffers;
  std::vector<ibv_mr*> registered_mrs;
  std::vector<void*> items;
  allocated_buffers.reserve(count);
  registered_mrs.reserve(count);
  items.reserve(count);

  for (size_t i = 0; i < count; ++i) {
    void* p = spdk_dma_malloc(buf_size, 4096, nullptr);
    if (p == nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "Failed to allocate DMA memory for mempool element");
      // cleanup
      for (auto* mr : registered_mrs) ibv_dereg_mr(mr);
      for (auto* buf : allocated_buffers) spdk_dma_free(buf);
      spdk_mempool_free(mp);
      return nullptr;
    }
    struct ibv_mr* mr = ibv_reg_mr(pd, p, buf_size, mr_access_flags);
    if (mr == nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "Failed to register MR for mempool element");
      spdk_dma_free(p);
      for (auto* mr2 : registered_mrs) ibv_dereg_mr(mr2);
      for (auto* buf : allocated_buffers) spdk_dma_free(buf);
      spdk_mempool_free(mp);
      return nullptr;
    }

    auto* item = (BufItem*)spdk_mempool_get(mp);
    if (item == nullptr) {
      ibv_dereg_mr(mr);
      spdk_dma_free(p);
      for (auto* mr2 : registered_mrs) ibv_dereg_mr(mr2);
      for (auto* buf : allocated_buffers) spdk_dma_free(buf);
      spdk_mempool_free(mp);
      return nullptr;
    }
    item->buf = p;
    item->mr = mr;
    items.push_back(item);

    allocated_buffers.push_back(p);
    registered_mrs.push_back(mr);
  }
  for (auto* item : items) {
    spdk_mempool_put(mp, item);
  }

  return mp;
}

static std::string GetLocalIpv4MatchingPrefix() {
  // First local IPv4 that starts with kClusterIpPrefix (cluster.sh base_ip).
  // Dies if none.
  const std::string& prefix = my_config::g_xz_config.GetClusterIpPrefix();
  std::string found;
  if (!FindLocalIpv4([&](const char* ip) {
        if (!std::string_view(ip).starts_with(prefix)) return false;
        found = ip;
        return true;
      })) {
    std::fprintf(stderr,
                 "XzConfig failed: kClusterIpPrefix getifaddrs failed\n");
    std::fflush(stderr);
    std::exit(1);
  }
  if (found.empty()) {
    std::fprintf(
        stderr,
        "XzConfig failed: kClusterIpPrefix no local IPv4 starts with %s\n",
        prefix.c_str());
    std::fflush(stderr);
    std::exit(1);
  }
  return found;
}

XzDK::XzDK(const std::vector<int>& while_t_cores, int listen_port,
           int which_ib_device)
    : listen_port_(listen_port),
      listener_(true, listen_port, GetLocalIpv4MatchingPrefix()) {
  auto accept_connections = [this] {
    pthread_setname_np(pthread_self(), "XzC");
    while (!stopping_listener_.load()) {
      try {
        std::string peer;
        auto socket = listener_.accept(peer);
        if (!stopping_listener_.load() && socket &&
            !xz_rdma::XzSockWrapper::ServerUnreachable(peer)) {
          EstablishConnection(peer, *socket, false, 15000);
        }
      } catch (const std::exception& e) {
        thread_safe_print::ThreadSafePrintLineToStdErr("XzDK accept: ",
                                                       e.what());
      }
    }
  };
  thread_safe_print::ThreadSafePrintLine(
      "XzDK initialized with reactor cores: ", while_t_cores);

  for (const auto& core : while_t_cores) {
    worker_requests_list_.emplace_back(
        std::make_unique<XzRpcWhileThreadWorkRequests>());
    while_threads_.emplace_back(std::make_unique<std::thread>(
        XzRpcWhileThread, core, worker_requests_list_.back().get(), this));
  }

  int ib_device_cnt = 0;

  ibv_devices_ = ibv_get_device_list(&ib_device_cnt);
  {
    std::vector<const char*> device_names;
    device_names.reserve(ib_device_cnt);
    for (int i = 0; i < ib_device_cnt; ++i) {
      auto* device = ibv_devices_[i];
      const char* n = device->name;
      device_names.push_back(n);
    }
    thread_safe_print::ThreadSafePrintLine("Found", ib_device_cnt,
                                           "IB devices: ", device_names);
  }

#define CHOOSE_IB_DEVICE_BY_BAME
#ifdef CHOOSE_IB_DEVICE_BY_BAME
  {
    const std::vector<std::string>& device_name =
        my_config::g_xz_config.GetIbDeviceNameList();
    for (int i = 0; i < ib_device_cnt; ++i) {
      auto* device = ibv_devices_[i];

      for (const auto& name : device_name) {
        if (std::string(device->name).find(name) != std::string::npos) {
          which_ib_device = i;
          thread_safe_print::ThreadSafePrintLine(
              "Choose IB device by name:", device->name, "at index",
              which_ib_device);
          break;
        }
      }
    }
  }
#endif

  ibv_device* choose_device = ibv_devices_[which_ib_device];
  ibv_device_context_ = ibv_open_device(choose_device);
  pd_ = ibv_alloc_pd(ibv_device_context_);
  ibv_device_attr dev_attr{};
  if (ibv_query_device(ibv_device_context_, &dev_attr) == 0) {
    if (dev_attr.max_qp_wr > 0) {
      qp_max_send_wr_ = std::min<uint32_t>(
          kMaxSendWr, static_cast<uint32_t>(dev_attr.max_qp_wr));
      qp_max_recv_wr_ = std::min<uint32_t>(
          kMaxRecvWr, static_cast<uint32_t>(dev_attr.max_qp_wr));
    }
    if (dev_attr.max_sge > 0) {
      qp_max_send_sge_ =
          std::min<uint32_t>(16u, static_cast<uint32_t>(dev_attr.max_sge));
      qp_max_recv_sge_ =
          std::min<uint32_t>(16u, static_cast<uint32_t>(dev_attr.max_sge));
    }
  }
  ibv_device_attr_ex dev_attr_ex{};
  if (ibv_query_device_ex(ibv_device_context_, nullptr, &dev_attr_ex) != 0 ||
      (dev_attr_ex.odp_caps.general_caps & IBV_ODP_SUPPORT) == 0) {
    mr_access_flags_ &= ~IBV_ACCESS_ON_DEMAND;
  }

  const int numa_socket = my_config::g_xz_config.GetNumaSocket();
  for (size_t i = 0; i < memory_pools_.size(); ++i) {
    const auto& pool = kMemoryPoolClasses[i];
    memory_pools_[i] =
        CreatePoolAndRegister(pd_, pool.name, pool.size, pool.capacity,
                              numa_socket, mr_access_flags_);
  }
  sock_connect_thread_ = std::thread(accept_connections);
  std::lock_guard lock(xzdk_instances_mu);
  xzdk_instances.push_back(this);
}

XzDKClient::Memory XzDK::AllocateMemory(uint64_t size, bool for_rdma) {
  const auto* pool_class = std::lower_bound(
      std::begin(kMemoryPoolClasses), std::end(kMemoryPoolClasses), size,
      [](const auto& entry, uint64_t requested) {
        return entry.size < requested;
      });
  const auto which_class =
      static_cast<WhichClass>(pool_class - std::begin(kMemoryPoolClasses));
  XzDKClient::Memory ret{};
  BufItem* bit = nullptr;
  if (which_class != kNoClass) {
    if (auto* pool = memory_pools_[which_class]) {
      bit = static_cast<BufItem*>(spdk_mempool_get(pool));
    }
  }
  if (bit == nullptr) {
    ret.data = static_cast<char*>(spdk_dma_malloc(size, 4096, nullptr));
    ret.size = size;
    if (ret.data == nullptr) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "XzDK::TryAllocate spdk_dma_malloc failed size=", size);
      ret.size = 0;
      return ret;
    }
    if (for_rdma) {
      ret.mr_ = ibv_reg_mr(pd_, ret.data, size, mr_access_flags_);
      if (ret.mr_ == nullptr) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "XzDK::TryAllocate ibv_reg_mr failed size=", size);
        spdk_dma_free(ret.data);
        ret.data = nullptr;
        ret.size = 0;
        return ret;
      }
      ret.lkey = ret.mr_->lkey;
    }
    ret.which_class = kNoClass;
    ret.item = nullptr;
  } else {
    ret.data = static_cast<char*>(bit->buf);
    ret.size = pool_class->size;
    ret.mr_ = bit->mr;
    ret.lkey = ret.mr_->lkey;
    ret.which_class = which_class;
    ret.item = bit;
  }
  assert(ret.mr_ != nullptr || for_rdma == false);

  return ret;
}

void XzDK::FreeMemory(XzDKClient::Memory& mem, bool not_rdma_reg) {
  if (mem.which_class != kNoClass) {
    assert(mem.item != nullptr);
    spdk_mempool_put(memory_pools_[mem.which_class], mem.item);
    return;
  }
  if (!not_rdma_reg && mem.mr_) ibv_dereg_mr(mem.mr_);
  spdk_dma_free(mem.data);
  mem = XzDKClient::Memory{};
}

XzDKClient XzDK::ConnectTo(const std::string& server_address, int port,
                           int connect_timeout_ms) {
  xz_rdma::XzSockWrapper connector(false, port, server_address);
  auto socket = connector.TryConnect(connect_timeout_ms);
  if (!socket) throw std::runtime_error("TCP connect failed");
  return XzDKClient(EstablishConnection(server_address, *socket, true, 15000));
}

std::shared_ptr<XzQpState> XzDK::EstablishConnection(
    const std::string& peer, const xz_rdma::XzSockWrapper::SockWrapper& socket,
    bool active, int handshake_timeout_ms) {
  thread_local std::minstd_rand psn(std::random_device{}());
  const auto deadline =
      Clock::now() + std::chrono::milliseconds(handshake_timeout_ms);
  const auto remaining_ms = [&] {
    return std::max<int>(
        0, std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now())
               .count());
  };
  XzAttribute remote{};
  const auto read_remote = [&] {
    if (!socket.ReadExact(reinterpret_cast<char*>(&remote), sizeof(remote),
                          remaining_ms())) {
      throw std::runtime_error("Read QP attributes failed");
    }
  };
  if (!active) {
    read_remote();
    // Only the listener may wait for pollers. Active connects can run on them.
    if (remote.instance) {
      std::lock_guard lock(retire_mu_);
      if (!RetirePeersLocked({peer}, false, 0, remote.instance)) {
        throw std::runtime_error("Cannot retire previous peer instance");
      }
    }
  }

  auto state = std::make_shared<XzRpcQpState>();
  state->peer_ip = peer;
  auto worker = std::make_unique<XzRpcWorkerCompleteQueueProcess>(state);
  worker->complete_queue_ =
      ibv_create_cq(ibv_device_context_,
                    std::max(kMaxCqes, qp_max_send_wr_ + qp_max_recv_wr_),
                    nullptr, nullptr, 0);
  if (worker->complete_queue_ == nullptr)
    throw std::runtime_error("ibv_create_cq failed");

  ibv_qp_init_attr init{
      .send_cq = worker->complete_queue_,
      .recv_cq = worker->complete_queue_,
      .cap = {.max_send_wr = qp_max_send_wr_,
              .max_recv_wr = qp_max_recv_wr_,
              .max_send_sge = qp_max_send_sge_,
              .max_recv_sge = qp_max_recv_sge_},
      .qp_type = IBV_QPT_RC,
  };
  state->qp = ibv_create_qp(pd_, &init);
  if (state->qp == nullptr) throw std::runtime_error("ibv_create_qp failed");

  const auto modify = [&](ibv_qp_attr& attr, int mask, const char* phase) {
    if (ibv_modify_qp(state->qp, &attr, IBV_QP_STATE | mask) != 0) {
      throw std::runtime_error(std::string("ibv_modify_qp failed at ") + phase);
    }
  };
  ibv_qp_attr attr{
      .qp_state = IBV_QPS_INIT,
      .qp_access_flags = IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ |
                         IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_ATOMIC,
      .pkey_index = 0,
      .port_num = kIbPort,
  };
  modify(attr, IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS, "INIT");

  XzAttribute local{};
  if (ibv_query_port(ibv_device_context_, kIbPort, &local.port_attr) != 0 ||
      ibv_query_gid(ibv_device_context_, kIbPort, 0, &local.gid) != 0) {
    throw std::runtime_error("Query IB port/GID failed");
  }
  local.instance = leveldb::ProcessBootInc();
  local.return_port = active ? listen_port_ : 0;
  local.queue_pair_num = state->qp->qp_num;
  local.package_sequence_number = psn() & 0xffffff;
  const auto write_local = [&] {
    if (!socket.WriteExact(reinterpret_cast<const char*>(&local), sizeof(local),
                           remaining_ms())) {
      throw std::runtime_error("Write QP attributes failed");
    }
  };
  if (active) {
    write_local();
    read_remote();
  }

  state->peer_instance = remote.instance;

  attr = {};
  attr.qp_state = IBV_QPS_RTR;
  attr.path_mtu = kMTU;
  attr.rq_psn = remote.package_sequence_number;
  attr.dest_qp_num = remote.queue_pair_num;
  attr.ah_attr = {.grh = {.dgid = remote.gid, .sgid_index = 0, .hop_limit = 1},
                  .dlid = remote.port_attr.lid,
                  .is_global = 1,
                  .port_num = kIbPort};
  attr.max_dest_rd_atomic = 16;
  attr.min_rnr_timer = 12;
  modify(attr,
         IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
             IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER,
         "RTR");

  attr = {};
  attr.qp_state = IBV_QPS_RTS;
  attr.timeout = 14;
  attr.retry_cnt = 7;
  attr.rnr_retry = 7;
  attr.sq_psn = local.package_sequence_number;
  attr.max_rd_atomic = 16;
  modify(attr,
         IBV_QP_TIMEOUT | IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY | IBV_QP_SQ_PSN |
             IBV_QP_MAX_QP_RD_ATOMIC,
         "RTS");

  const auto size = qp_max_recv_wr_ * kEachReceiveBufferSize;
  worker->recv_buffer_ =
      static_cast<char*>(spdk_dma_malloc(size, 4096, nullptr));
  if (worker->recv_buffer_ == nullptr)
    throw std::runtime_error("Receive DMA allocation failed");
  worker->recv_mr_ =
      ibv_reg_mr(pd_, worker->recv_buffer_, size, mr_access_flags_);
  if (worker->recv_mr_ == nullptr)
    throw std::runtime_error("Receive ibv_reg_mr failed");

  const auto poller =
      current_reactor_.fetch_add(1) % worker_requests_list_.size();
  XzIbMultiReceiveRequestWrap receives;
  worker->recv_data_.reserve(qp_max_recv_wr_);
  worker->recv_requests_.reserve(qp_max_recv_wr_);
  for (uint32_t i = 0; i < qp_max_recv_wr_; ++i) {
    auto* data = worker->recv_buffer_ + i * kEachReceiveBufferSize;
    XzIbMultiSgeWrap sge(1);
    sge.PrepareForLocal(0, data, kEachReceiveBufferSize,
                        worker->recv_mr_->lkey);
    worker->recv_data_.push_back(std::make_unique<ReceivedData>(
        ReceivedData{data, this, state->peer_ip}));
    worker->recv_requests_.push_back(std::make_unique<XzIbReceiveRequestWrap>(
        std::move(sge), ReceiveRequestCompleteCallback,
        worker->recv_data_.back().get()));
    receives.AppendWork(*worker->recv_requests_.back());
  }
  worker->posted_receives_ = receives.SendDoorbell(state->qp);
  if (worker->posted_receives_ != qp_max_recv_wr_) {
    throw std::runtime_error("Initial receive post failed");
  }

  std::lock_guard lock(peer_qps_mu_);
  if (stopping_listener_.load() ||
      !xz_rdma::XzSockWrapper::AdmitPeer(peer, remote.instance)) {
    throw std::runtime_error("Peer retired during handshake");
  }
  if (!active) write_local();
  if (!active && remote.instance != 0 && remote.return_port > 0) {
    EndpointInstance(peer, remote.return_port).store(remote.instance);
  }
  peer_qps_.push_back(state);
  try {
    worker_requests_list_[poller]->AddWorkRequest(worker.get());
  } catch (...) {
    peer_qps_.pop_back();
    throw;
  }
  worker.release();
  return state;
}

template <ibv_wr_opcode Opcode>
static void SendDoorbellBatches(
    const std::shared_ptr<XzQpState>& qp_state,
    std::vector<XzIbSendWorkRequest<Opcode>>& requests) {
  _mm_mfence();
  const size_t total = requests.size();
  for (size_t next = 0; next < total;) {
    XzIbSendDoorbell<Opcode> doorbell;
    const size_t end =
        next + std::min(total - next, size_t{kMaxDoorbellBatchSize});
    for (; next < end; ++next) doorbell.AppendWork(requests[next]);
    doorbell.SendDoorbell(qp_state);
  }
}

void XzDKClient::SendRequest(std::vector<XzIbvSendRequestWrap>& requests) {
  SendDoorbellBatches(qp_state_, requests);
}

void XzDKClient::SendRequest(std::vector<XzIbvRdmaReadRequestWrap>& requests) {
  SendDoorbellBatches(qp_state_, requests);
}

void XzDKClient::SendRequest(std::vector<XzIbvRdmaWriteRequestWrap>& requests) {
  _mm_mfence();
  MultiXzIbvRdmaWriteRequestWrap multi_write;
  for (auto& request : requests) {
    multi_write.AppendWork(request);
  }
  multi_write.SendDoorbell(qp_state_);
}

XzIbvSendRequestWrap XzDKClient::BuildOneSendRequest(
    const Memory& memory, void (*call_back)(void*), void* call_back_arg,
    void (*error_call_back)(void*, ibv_wc_status)) {
  if (memory.size > kEachReceiveBufferSize) {
    throw std::runtime_error(
        "Memory size exceeds maximum allowed size for send request");
  }
  XzIbMultiSgeWrap sge_list(1);
  sge_list.PrepareForLocal(0, memory.data, memory.size, memory.lkey);
  return {std::move(sge_list), call_back, call_back_arg, error_call_back};
}

XzIbvRdmaReadRequestWrap XzDKClient::BuildOneRdmaReadRequest(
    const Memory& memory, uint64_t offset, uint64_t size, uint32_t rkey,
    void (*call_back)(void*), void* call_back_arg,
    void (*error_call_back)(void*, ibv_wc_status)) {
  if (memory.size < size) {
    throw std::runtime_error("Memory size is too small for RDMA read");
  }
  XzIbMultiSgeWrap sge_list(1);
  sge_list.PrepareForLocal(0, memory.data, size, memory.lkey);
  return {std::move(sge_list), offset,        rkey,
          call_back,           call_back_arg, error_call_back};
}

XzIbvRdmaWriteRequestWrap XzDKClient::BuildOneRdmaWriteRequest(
    const Memory& memory, uint64_t offset, uint64_t size, uint32_t rkey,
    void (*call_back)(void*), void* call_back_arg,
    void (*error_call_back)(void*, ibv_wc_status)) {
  if (memory.size < size) {
    throw std::runtime_error("Memory size is too small for RDMA write");
  }
  XzIbMultiSgeWrap sge_list(1);
  sge_list.PrepareForLocal(0, memory.data, size, memory.lkey);
  return {std::move(sge_list), offset,        rkey,
          call_back,           call_back_arg, error_call_back};
}

}  // namespace spdk_env
