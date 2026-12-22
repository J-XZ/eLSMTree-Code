#include "distributed_env_util/xz_ib_wrap.h"
#include "thread_safe_printx.h"
#include "distributed_env_util/xz_rpc_workers.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <mutex>
#include <pthread.h>
#include <thread>
#include <list>

namespace spdk_env {

namespace {

struct QueuedSend {
  std::shared_ptr<XzQpState> state;
  ibv_send_wr* wr;
  uint32_t count;
};

void FailSendWrChain(ibv_send_wr* wr, ibv_wc_status status) {
  while (wr != nullptr) {
    auto* next = wr->next;
    HandleXzdkWcError(reinterpret_cast<GenerageCompleteRequest*>(wr->wr_id),
                      status);
    wr = next;
  }
}

bool Retryable(int result) { return result == ENOMEM || result == EAGAIN; }

int PostSend(XzQpState& state, ibv_send_wr*& wr, uint32_t& count) {
  state.pending_sends.fetch_add(count, std::memory_order_relaxed);
  ibv_send_wr* bad = nullptr;
  const int result = ibv_post_send(state.qp, wr, &bad);
  if (result == 0) {
    wr = nullptr;
    count = 0;
  } else {
    if (bad != nullptr) {
      wr = bad;
      count = 0;
      for (auto* pending = bad; pending != nullptr; pending = pending->next) {
        ++count;
      }
    }
    state.pending_sends.fetch_sub(count, std::memory_order_relaxed);
  }
  return result;
}

class SendQueueState;
std::mutex send_queues_mu;
std::list<SendQueueState*> send_queues;

class SendQueueState {
 public:
  SendQueueState() {
    std::lock_guard lock(send_queues_mu);
    send_queues.push_back(this);
  }

  ~SendQueueState() {
    {
      std::lock_guard lock(mtx_);
      stop_ = true;
    }
    cv_.notify_all();
    if (worker_.joinable()) worker_.join();
    std::lock_guard lock(send_queues_mu);
    send_queues.remove(this);
  }

  void Post(const std::shared_ptr<XzQpState>& state, ibv_send_wr* wr,
            uint32_t count) {
    state->active_posters.fetch_add(1);
    int result = 0;
    if (!state->retired.load()) {
      result = queueing_.load(std::memory_order_acquire)
                   ? EAGAIN
                   : PostSend(*state, wr, count);
      if (Retryable(result)) {
        try {
          Enqueue({state, wr, count});
          wr = nullptr;
        } catch (const std::exception& e) {
          thread_safe_print::ThreadSafePrintLineToStdErr("XQT enqueue: ",
                                                         e.what());
        }
      }
    }
    state->active_posters.fetch_sub(1, std::memory_order_release);

    if (wr != nullptr) {
      if (result != 0) {
        thread_safe_print::ThreadSafePrintLineToStdErr("ibv_post_send: ",
                                                       strerror(result));
      }
      FailSendWrChain(wr,
                      result == 0 ? IBV_WC_WR_FLUSH_ERR : IBV_WC_GENERAL_ERR);
    }
  }

  void DrainRetiredPeer(const std::string& peer_ip) {
    std::deque<QueuedSend> retired;
    {
      std::unique_lock lock(mtx_);
      for (auto it = pending_.begin(); it != pending_.end();) {
        if (it->state->peer_ip == peer_ip) {
          retired.push_back(std::move(*it));
          it = pending_.erase(it);
        } else {
          ++it;
        }
      }
      cv_.wait(lock, [&] {
        return active_ == nullptr || active_->peer_ip != peer_ip;
      });
    }
    for (const auto& item : retired)
      FailSendWrChain(item.wr, IBV_WC_WR_FLUSH_ERR);
  }

 private:
  void Enqueue(QueuedSend item) {
    {
      std::lock_guard lock(mtx_);
      if (!worker_.joinable()) worker_ = std::thread([this] { Run(); });
      pending_.push_back(std::move(item));
      queueing_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
  }

  void Run() {
    pthread_setname_np(pthread_self(), "XQT");
    constexpr int kMaxRetries = 5000;
    for (;;) {
      QueuedSend item;
      {
        std::unique_lock lock(mtx_);
        if (pending_.empty()) {
          queueing_.store(false, std::memory_order_release);
          cv_.wait(lock, [this] { return stop_ || !pending_.empty(); });
          if (pending_.empty()) return;
        }
        item = std::move(pending_.front());
        pending_.pop_front();
        active_ = item.state.get();
      }

      int result = 0;
      for (int attempt = 0; item.wr != nullptr && attempt < kMaxRetries;
           ++attempt) {
        item.state->active_posters.fetch_add(1);
        const bool retired = item.state->retired.load();
        if (!retired) result = PostSend(*item.state, item.wr, item.count);
        item.state->active_posters.fetch_sub(1, std::memory_order_release);
        if (retired || !Retryable(result)) break;
        std::this_thread::sleep_for(std::chrono::microseconds(200));
      }
      if (item.wr != nullptr) {
        const bool retired = item.state->retired.load();
        if (!retired) {
          thread_safe_print::ThreadSafePrintLineToStdErr("XQT ibv_post_send: ",
                                                         strerror(result));
        }
        FailSendWrChain(item.wr,
                        retired ? IBV_WC_WR_FLUSH_ERR : IBV_WC_GENERAL_ERR);
      }
      {
        std::lock_guard lock(mtx_);
        active_ = nullptr;
      }
      cv_.notify_all();
    }
  }

  std::mutex mtx_;
  std::condition_variable cv_;
  std::atomic<bool> queueing_{false};
  bool stop_ = false;
  std::deque<QueuedSend> pending_;
  XzQpState* active_ = nullptr;
  std::thread worker_;
};

thread_local SendQueueState send_queue_state;

}  // namespace

void DrainRetiredPeer(const std::string& peer_ip) {
  std::lock_guard lock(send_queues_mu);
  for (auto* queue : send_queues) queue->DrainRetiredPeer(peer_ip);
}

XzIbMultiSgeWrap::XzIbMultiSgeWrap(int num_sge)
    : num_sges_(num_sge), sges_(std::make_unique<ibv_sge[]>(num_sge)) {}
XzIbMultiSgeWrap::XzIbMultiSgeWrap(XzIbMultiSgeWrap&& other) noexcept
    : num_sges_(other.num_sges_), sges_(std::move(other.sges_)) {
  other.num_sges_ = 0;
  other.sges_ = nullptr;
}
XzIbMultiSgeWrap& XzIbMultiSgeWrap::operator=(
    XzIbMultiSgeWrap&& other) noexcept {
  if (this != &other) {
    num_sges_ = other.num_sges_;
    sges_ = std::move(other.sges_);
    other.num_sges_ = 0;
    other.sges_ = nullptr;
  }
  return *this;
}
void XzIbMultiSgeWrap::PrepareForLocal(int i, void* addr, uint32_t length,
                                       uint32_t lkey) {
  sges_[i] = {
      .addr = reinterpret_cast<uint64_t>(addr),
      .length = length,
      .lkey = lkey,
  };
}
void XzIbMultiReceiveRequestWrap::AppendWork(XzIbReceiveRequestWrap& request) {
  num_wr_++;
  if (head_ == nullptr) {
    head_ = request.recv_wr_.get();
    tail_ = head_;
  } else {
    tail_->next = request.recv_wr_.get();
    tail_ = tail_->next;
  }
  request.recv_wr_->next = nullptr;
}

uint32_t XzIbMultiReceiveRequestWrap::SendDoorbell(ibv_qp* qp) {
  if (num_wr_ == 0) return 0;
  const int result = ibv_post_recv(qp, head_, &bad_wr_);
  auto posted = num_wr_;
  if (result != 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr("ibv_post_recv: ",
                                                   strerror(result));
    if (bad_wr_ == nullptr) {
      posted = 0;
    } else {
      for (auto* failed = bad_wr_; failed != nullptr; failed = failed->next)
        --posted;
    }
  }
  num_wr_ = 0;
  head_ = nullptr;
  tail_ = nullptr;
  bad_wr_ = nullptr;
  return posted;
}

template <ibv_wr_opcode Opcode>
void XzIbSendDoorbell<Opcode>::AppendWork(
    XzIbSendWorkRequest<Opcode>& request) {
  auto* wr = request.send_wr_.get();
  wr->next = nullptr;
  if (tail_) {
    tail_->next = wr;
  } else {
    head_ = wr;
  }
  tail_ = wr;
  ++num_wr_;
}

template <ibv_wr_opcode Opcode>
void XzIbSendDoorbell<Opcode>::SendDoorbell(
    const std::shared_ptr<XzQpState>& qp_state) {
  if (num_wr_ == 0) return;
  send_queue_state.Post(qp_state, head_, num_wr_);
  num_wr_ = 0;
  head_ = nullptr;
  tail_ = nullptr;
}

template class XzIbSendDoorbell<IBV_WR_SEND>;
template class XzIbSendDoorbell<IBV_WR_RDMA_READ>;
template class XzIbSendDoorbell<IBV_WR_RDMA_WRITE>;

}  // namespace spdk_env
