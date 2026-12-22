#pragma once

#include <grpcpp/client_context.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <thread>
#include <utility>

// gRPC's default recv cap is 4MiB. After storage failover an L0
// DoSubCompactionGroup can pack hundreds of SST rounds into one RPC
// (s8_40: 596 L0 files → RESOURCE_EXHAUSTED, drain never starts).
inline constexpr int kXzGrpcMaxMessageBytes = 64 * 1024 * 1024;

inline constexpr std::chrono::seconds kXzGrpcDefaultTimeout{180};

struct XzGrpcAttemptOptions {
  std::chrono::system_clock::time_point deadline{};
  bool wait_for_ready = false;
};

class XzGrpcPeerCancellation {
 public:
  explicit XzGrpcPeerCancellation(std::string address) : address(std::move(address)) {}

  class Registration {
   public:
    ~Registration() { Reset(); }

    Registration()                                = default;
    Registration(const Registration &)            = delete;
    Registration &operator=(const Registration &) = delete;

    void Bind(XzGrpcPeerCancellation &peer, grpc::ClientContext &context) {
      const auto generation = peer.generation_.load(std::memory_order_acquire);
      context_              = &context;
      slot_                 = peer.Register(context_);
      if (peer.generation_.load(std::memory_order_seq_cst) != generation) {
        context.TryCancel();
      }
    }

    void Reset() {
      if (slot_ == nullptr) {
        return;
      }
      auto *expected = context_;
      while (
        !slot_->context.compare_exchange_strong(expected, nullptr, std::memory_order_acq_rel)) {
        std::this_thread::yield();
        expected = context_;
      }
      slot_ = nullptr;
    }

   private:
    struct Slot {
      std::atomic<grpc::ClientContext *> context{nullptr};
      Slot *next = nullptr;
    };

    friend class XzGrpcPeerCancellation;
    Slot *slot_                   = nullptr;
    grpc::ClientContext *context_ = nullptr;
  };

  void CancelActiveCalls() {
    generation_.fetch_add(1, std::memory_order_seq_cst);
    for (auto *slot = slots_.load(std::memory_order_seq_cst); slot != nullptr; slot = slot->next) {
      auto *context = slot->context.load(std::memory_order_seq_cst);
      if (
        context == nullptr || context == &cancelling_ ||
        !slot->context.compare_exchange_strong(context, &cancelling_, std::memory_order_seq_cst)
      ) {
        continue;
      }
      context->TryCancel();
      slot->context.store(context, std::memory_order_release);
    }
  }

  const std::string address;
  XzGrpcPeerCancellation *next = nullptr;

 private:
  Registration::Slot *Register(grpc::ClientContext *context) {
    auto *head = slots_.load(std::memory_order_seq_cst);
    for (auto *slot = head; slot != nullptr; slot = slot->next) {
      grpc::ClientContext *empty = nullptr;
      if (
        slot->context.load(std::memory_order_relaxed) == nullptr &&
        slot->context.compare_exchange_strong(empty, context, std::memory_order_seq_cst)
      ) {
        return slot;
      }
    }
    auto *slot = new Registration::Slot;
    slot->context.store(context, std::memory_order_relaxed);
    do {
      slot->next = head;
    } while (!slots_.compare_exchange_weak(head, slot, std::memory_order_seq_cst));
    return slot;
  }

  static_assert(std::atomic<Registration::Slot *>::is_always_lock_free);
  static_assert(std::atomic<uint64_t>::is_always_lock_free);
  std::atomic<uint64_t> generation_{0};
  std::atomic<Registration::Slot *> slots_{nullptr};
  grpc::ClientContext cancelling_;
};

inline std::atomic<XzGrpcPeerCancellation *> xz_grpc_peers{nullptr};

inline XzGrpcPeerCancellation &XzGrpcRegisterPeer(const std::string &address) {
  auto *head                        = xz_grpc_peers.load(std::memory_order_acquire);
  XzGrpcPeerCancellation *candidate = nullptr;
  do {
    for (auto *peer = head; peer != nullptr; peer = peer->next) {
      if (peer->address == address) {
        delete candidate;
        return *peer;
      }
    }
    if (candidate == nullptr) {
      candidate = new XzGrpcPeerCancellation(address);
    }
    candidate->next = head;
  } while (!xz_grpc_peers.compare_exchange_weak(head, candidate));
  return *candidate;
}

inline void XzGrpcCancelPeer(const std::string &endpoint) {
  for (auto *peer = xz_grpc_peers.load(std::memory_order_acquire); peer != nullptr;
       peer       = peer->next) {
    if (peer->address == endpoint) {
      peer->CancelActiveCalls();
    }
  }
}

inline std::atomic<bool> &XzGrpcCancelFlag() {
  static std::atomic<bool> flag{false};
  return flag;
}

inline void XzGrpcRequestCancel() { XzGrpcCancelFlag().store(true, std::memory_order_release); }

inline void XzGrpcClearCancel() { XzGrpcCancelFlag().store(false, std::memory_order_release); }

inline bool XzGrpcShutdownRequested() { return XzGrpcCancelFlag().load(std::memory_order_acquire); }

inline void XzGrpcApplyAttempt(grpc::ClientContext *ctx, const XzGrpcAttemptOptions &opts) {
  if (opts.deadline.time_since_epoch().count() != 0) {
    ctx->set_deadline(opts.deadline);
  }
  if (opts.wait_for_ready) {
    ctx->set_wait_for_ready(true);
  }
}
