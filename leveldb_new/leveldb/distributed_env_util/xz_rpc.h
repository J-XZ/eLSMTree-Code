#pragma once

#include <array>

#include "distributed_env_util/xz_rpc_while_thread.h"
#include "distributed_env_util/xz_sock_wrapper.h"
#include "spdk/env.h"
#include <boost/lockfree/queue.hpp>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <unordered_map>
#include <cstdlib>
#include <infiniband/verbs.h>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace my_signal {
class MySignal;
}

namespace spdk_env {

extern thread_local int which_client;
XzDKClient* GetClient(const std::string& node, int port, spdk_env::XzDK* xzdk,
                      int* which_client = nullptr, void* to_hash = nullptr);

XzDKClient* TryGetClient(const std::string& node, int port, XzDK* xzdk,
                         int* which_client = nullptr, void* to_hash = nullptr,
                         int connect_timeout_ms = 500);

void DropClient(const std::string& node, int port, bool retired_only = false);
void DropUnreachableClients();
void DropClientOnCores(const std::string& node, int port,
                       const std::vector<int>& cores);

// Inflight XzDK read/write waits keyed by MySignal*.
// FailSlot marks the dest IP unreachable then FailNotify's matching waits so
// compaction does not Wait forever after my_nvmf_target is gone. Unregister
// is O(1); do not key the live map by IP (s8_38: O(n) Unregister under the
// wait mutex stalled sibling Register / DoSub writes). One signal may be
// registered for several IPs (iterator parent + striped blocks). Iterators
// register the parent once per unique dest IP, not per physical block.
enum class XzdkIoWaitKind : uint8_t {
  kGeneric = 0,
  kCompaction = 1,
};

void RegisterXzdkIoWait(const std::string& server_ip, my_signal::MySignal* sg,
                        XzdkIoWaitKind kind = XzdkIoWaitKind::kGeneric);
void UnregisterXzdkIoWait(const std::string& server_ip,
                          my_signal::MySignal* sg);
void FailXzdkIoWaitsToServer(const std::string& server_ip);
// Wake compaction ReadBlocks/WriteBlocks waits on every storage IP. Copy
// catchup and flush waits stay registered. AddReplica quiesce must drain
// subCom on surviving replicas without aborting replica L0 copy.
void FailXzdkCompactionIoWaits();
std::size_t CountXzdkIoWaits();

// Task-level CQ error probe: first/last timestamp + count. CQ poller
// only does atomics after the first FaTs. Dump at unfreeze / copy_sync /
// first write. Not per-WR.
void ArmFaCqErrProbes();
void NoteFaCqError();
void DumpFaCqErrSummary(const char* where);

constexpr int kMaxDoorbellBatchSize = 16;

extern std::vector<int> storage_node_spdk_reactor_cores;

extern thread_local int who_am_i;

int GetLastOctetOf10101X();

inline int GetWhoAmI() {
  if (who_am_i == -1) {
    who_am_i = GetLastOctetOf10101X();
  }
  return who_am_i;
}

}  // namespace spdk_env

namespace spdk_env {

constexpr uint32_t kMaxSendWr = 4096;
constexpr uint32_t kMaxRecvWr = 4096;
constexpr uint32_t kMaxCqes = 4096;
constexpr uint64_t kEachReceiveBufferSize = 4096;

constexpr enum ibv_mtu kMTU = IBV_MTU_4096;
constexpr uint8_t kIbPort = 1;
constexpr int kMemoryRegionFlag =
    IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ |
    IBV_ACCESS_REMOTE_ATOMIC | IBV_ACCESS_ON_DEMAND | IBV_ACCESS_HUGETLB;

struct alignas(64) PeerBdevInflight {
  std::atomic<uint64_t> writes{0};
  std::atomic<uint64_t> reads{0};
  std::atomic<bool> qp_draining{false};

  bool WaitUntil(std::chrono::steady_clock::time_point deadline) const;
};

inline constexpr size_t kPeerBdevSlots = 256;
void ConfigurePeerBdevDelay();

class XzDK {
 public:
  XzDK(const std::vector<int>& while_t_cores, int listen_port,
       int which_ib_device);

  ~XzDK();

  XzDKClient ConnectTo(const std::string& server_address, int port,
                       int connect_timeout_ms);
  bool RetireComputePeer(uint32_t id, uint64_t boot, const std::string& ip);
  bool RetirePeers(const std::vector<std::string>& peer_ips);
  PeerBdevInflight& PeerBdev(size_t slot) { return peer_bdev_[slot]; }
  static void ReadmitStoragePeer(const std::string& ip, int port);
  static bool RetireProcessPeers(const std::vector<std::string>& peer_ips);
  void WaitIfRetiring();

  XzDKClient::Memory AllocateMemory(uint64_t size, bool for_rdma = true);
  void FreeMemory(XzDKClient::Memory& mem, bool not_rdma_reg = false);

 private:
  std::shared_ptr<XzQpState> EstablishConnection(
      const std::string& peer,
      const xz_rdma::XzSockWrapper::SockWrapper& socket, bool active,
      int handshake_timeout_ms);
  bool RetirePeersLocked(const std::vector<std::string>& peer_ips,
                         bool shutdown, uint64_t compute_boot = 0,
                         uint64_t keep_instance = 0);
  std::array<PeerBdevInflight, kPeerBdevSlots> peer_bdev_;

  std::mutex retire_mu_;
  std::mutex peer_qps_mu_;
  std::vector<std::shared_ptr<XzRpcQpState>> peer_qps_;
  std::atomic<unsigned> retiring_count_{0};
  std::mutex retirement_wait_mu_;
  std::condition_variable retirement_done_;

  const int listen_port_;

  std::vector<std::unique_ptr<XzRpcWhileThreadWorkRequests>>
      worker_requests_list_;
  std::vector<std::unique_ptr<std::thread>> while_threads_;

  xz_rdma::XzSockWrapper listener_;
  std::atomic<bool> stopping_listener_{false};
  std::thread sock_connect_thread_;

  ibv_device** ibv_devices_ = nullptr;
  struct ibv_context* ibv_device_context_ = nullptr;
  struct ibv_pd* pd_ = nullptr;
  uint32_t qp_max_send_wr_ = kMaxSendWr;
  uint32_t qp_max_recv_wr_ = kMaxRecvWr;
  uint32_t qp_max_send_sge_ = 16;
  uint32_t qp_max_recv_sge_ = 16;
  int mr_access_flags_ = kMemoryRegionFlag;

  std::atomic<uint64_t> current_reactor_ = 0;

  std::array<spdk_mempool*, kNoClass> memory_pools_{};
};

enum class XzRpcRequestKind {
  kUnknown = 0,
  kReadBlocks = 3,
  kReadBlocksPrepareOk = 4,
  kMayIFreeBuffer = 5,
  kFreeBuffer = 6,
  kWriteBlocks = 7,
  kIoFailed = 9,
};

struct __attribute__((packed)) ReadTask {
  uint64_t lba_offset{};
  uint64_t lba_cnt{};
  uint64_t ret_signal_addr{};

  ReadTask(uint64_t lba_offset, uint64_t lba_cnt, uint64_t ret_signal_addr)
      : lba_offset(lba_offset),
        lba_cnt(lba_cnt),
        ret_signal_addr(ret_signal_addr) {}
  ReadTask() = default;
};

struct __attribute__((packed)) WriteTask {
  uint64_t lba_offset{};
  uint64_t to_write_bytes{};
  uint64_t remote_buffer_addr{};
  uint32_t remote_buffer_rkey{};
  uint64_t ret_signal_addr{};

  WriteTask(uint64_t lba_offset, uint64_t to_write_bytes,
            uint64_t remote_buffer_addr, uint64_t ret_signal_addr)
      : lba_offset(lba_offset),
        to_write_bytes(to_write_bytes),
        remote_buffer_addr(remote_buffer_addr),
        ret_signal_addr(ret_signal_addr) {}
  WriteTask() = default;
};

class FreeMemLedger {
 public:
  uint64_t Register(const std::string& peer_ip, XzDKClient::Memory mem,
                    XzDK* xzdk);
  bool ReleaseByToken(uint64_t token, const std::string& peer_ip);
  size_t SweepPeer(const std::string& peer_ip);

 private:
  struct Entry {
    std::string peer_ip;
    XzDKClient::Memory mem;
    XzDK* xzdk;
    void Release();
  };
  std::mutex mu_;
  uint64_t next_token_ = 1;
  std::unordered_map<uint64_t, Entry> entries_;
};

extern FreeMemLedger prefetch_ledger;

bool SendFreeBuffer(XzDK* xzdk, const std::string& peer, uint64_t token,
                    uint32_t lkey);

}  // namespace spdk_env
