#pragma once

#include "distributed_env_util/xz_ib_wrap.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <boost/lockfree/queue.hpp>
#include <cstdint>
#include <future>
#include <vector>

namespace spdk_env {

void HandleXzdkWcError(GenerageCompleteRequest* req, ibv_wc_status status);
void NoteFaCqError();

class XzRpcWorker {
 public:
  friend class XzRpcWorkerBye;
  friend class XzRpcWorkerRetirePeers;
  XzRpcWorker() = default;

  virtual ~XzRpcWorker();
  virtual void operator()();

  bool IsBye();
  bool IsRetire() const { return type_ == WorkerType::kRetire; }
  auto* GetArg() { return arg_; }

  enum class WorkerType : uint8_t {
    kUnknown = 0,
    kBye = 1,
    kRetire = 2,
  };

 private:
  WorkerType type_ = XzRpcWorker::WorkerType::kUnknown;
  void* arg_ = nullptr;
};

class XzRpcWorkerBye : public XzRpcWorker {
 public:
  XzRpcWorkerBye();
  ~XzRpcWorkerBye() override;

  void operator()() override {}
};

class XzDK;

struct ReceivedData {
  const char* data;
  XzDK* xz_dk;
  const std::string& peer_ip;
};

// Keep handshake metadata local to RPC. Send queues use the base state.
struct XzRpcQpState : XzQpState {
  uint64_t peer_instance = 0;
};

class XzRpcWorkerCompleteQueueProcess : public XzRpcWorker {
 public:
  explicit XzRpcWorkerCompleteQueueProcess(std::shared_ptr<XzRpcQpState> state)
      : qp_state_(std::move(state)) {}

  ~XzRpcWorkerCompleteQueueProcess() override;
  void operator()() override;
  bool RetireAndDrainOnPoller(std::chrono::steady_clock::time_point deadline);
  const XzRpcQpState& State() const { return *qp_state_; }

 private:
  friend class XzDK;
  int Poll(bool draining);

  std::shared_ptr<XzRpcQpState> qp_state_;
  ibv_cq* complete_queue_ = nullptr;
  ibv_mr* recv_mr_ = nullptr;
  char* recv_buffer_ = nullptr;
  uint32_t posted_receives_ = 0;
  std::vector<std::unique_ptr<XzIbReceiveRequestWrap>> recv_requests_;
  std::vector<std::unique_ptr<ReceivedData>> recv_data_;
};

class XzRpcWorkerRetirePeers : public XzRpcWorker {
 public:
  XzRpcWorkerRetirePeers(const std::vector<std::string>& peers,
                         std::chrono::steady_clock::time_point deadline,
                         uint64_t keep_instance = 0)
      : peers(peers), deadline(deadline), keep_instance(keep_instance) {
    type_ = WorkerType::kRetire;
  }

  static bool Matches(const XzRpcQpState& state,
                      const std::vector<std::string>& peers,
                      uint64_t keep_instance) {
    return (!keep_instance ||
            (state.peer_instance && state.peer_instance != keep_instance)) &&
           std::find(peers.begin(), peers.end(), state.peer_ip) != peers.end();
  }

  bool Matches(const XzRpcQpState& state) const {
    return Matches(state, peers, keep_instance);
  }

  const std::vector<std::string> peers;
  const std::chrono::steady_clock::time_point deadline;
  const uint64_t keep_instance;
  std::promise<bool> done;
};

}  // namespace spdk_env
