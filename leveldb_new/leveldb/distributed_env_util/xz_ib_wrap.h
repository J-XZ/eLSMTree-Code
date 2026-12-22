#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <infiniband/verbs.h>
#include <memory>
#include <string>
#include <utility>

namespace spdk_env {

struct XzQpState {
  std::string peer_ip;
  ibv_qp* qp = nullptr;
  std::atomic<bool> retired{false};
  std::atomic<int32_t> active_posters{0};
  std::atomic<int32_t> pending_sends{0};
};

void DrainRetiredPeer(const std::string& peer_ip);

class XzIbMultiSgeWrap {
 public:
  ~XzIbMultiSgeWrap() = default;

  explicit XzIbMultiSgeWrap(int num_sge);
  XzIbMultiSgeWrap(XzIbMultiSgeWrap&& other) noexcept;
  XzIbMultiSgeWrap& operator=(XzIbMultiSgeWrap&& other) noexcept;

  [[nodiscard]] size_t GetNumSge() const { return num_sges_; }
  [[nodiscard]] ibv_sge* GetSgeListPtr() const { return sges_.get(); }

  void PrepareForLocal(int i, void* addr, uint32_t length, uint32_t lkey);

 private:
  uint32_t num_sges_ = 0;
  std::unique_ptr<ibv_sge[]> sges_;
};

class GenerageCompleteRequest {
 public:
  friend class XzIbReceiveRequestWrap;
  template <ibv_wr_opcode>
  friend class XzIbSendWorkRequest;
  void CallBack() {
    if (call_back_fn_ != nullptr) {
      call_back_fn_(call_back_arg_);
    }
  }
  void CallBackError(ibv_wc_status status) {
    if (error_call_back_fn_ != nullptr) {
      error_call_back_fn_(call_back_arg_, status);
    } else {
      CallBack();
    }
  }
  virtual bool IsReusableReceive() { return false; }
  virtual ~GenerageCompleteRequest() = default;

 private:
  GenerageCompleteRequest(void (*call_back_fn)(void*), void* call_back_arg,
                          void (*error_call_back)(void*,
                                                  ibv_wc_status) = nullptr)
      : call_back_fn_(call_back_fn),
        call_back_arg_(call_back_arg),
        error_call_back_fn_(error_call_back) {}

  void (*call_back_fn_)(void*) = nullptr;
  void* call_back_arg_ = nullptr;
  void (*error_call_back_fn_)(void*, ibv_wc_status) = nullptr;
};

class XzIbReceiveRequestWrap : public GenerageCompleteRequest {
 public:
  friend class XzIbMultiReceiveRequestWrap;
  XzIbReceiveRequestWrap(XzIbMultiSgeWrap&& sge_list, void (*call_back)(void*),
                         void* call_back_arg)
      : GenerageCompleteRequest(call_back, call_back_arg),
        recv_wr_(std::make_unique<ibv_recv_wr>()),
        sge_wrap_(std::move(sge_list)) {
    auto* recv_wr = recv_wr_.get();
    recv_wr->next = nullptr;
    recv_wr->num_sge = static_cast<uint32_t>(sge_wrap_.GetNumSge());
    recv_wr->wr_id = (uint64_t)this;
    recv_wr->sg_list = sge_wrap_.GetSgeListPtr();
  }
  bool IsReusableReceive() override { return true; }
  ~XzIbReceiveRequestWrap() override = default;
  XzIbReceiveRequestWrap(XzIbReceiveRequestWrap&& other) = delete;
  XzIbReceiveRequestWrap& operator=(XzIbReceiveRequestWrap&& other) = delete;

 private:
  std::unique_ptr<ibv_recv_wr> recv_wr_;
  XzIbMultiSgeWrap sge_wrap_;
};

class XzIbMultiReceiveRequestWrap {
 public:
  XzIbMultiReceiveRequestWrap() = default;
  void AppendWork(XzIbReceiveRequestWrap& request);

  uint32_t SendDoorbell(ibv_qp* qp);

 private:
  ibv_recv_wr* head_ = nullptr;
  ibv_recv_wr* tail_ = nullptr;
  ibv_recv_wr* bad_wr_ = nullptr;
  uint32_t num_wr_ = 0;
};

template <ibv_wr_opcode Opcode>
class XzIbSendDoorbell;

template <ibv_wr_opcode Opcode>
class XzIbSendWorkRequest : public GenerageCompleteRequest {
 public:
  friend class XzIbSendDoorbell<Opcode>;

  XzIbSendWorkRequest(XzIbMultiSgeWrap&& sge_list, void (*call_back)(void*),
                      void* call_back_arg,
                      void (*error_call_back)(void*, ibv_wc_status) = nullptr)
    requires(Opcode == IBV_WR_SEND)
      : XzIbSendWorkRequest(std::move(sge_list), call_back, call_back_arg,
                            error_call_back, 0, 0) {}

  XzIbSendWorkRequest(XzIbMultiSgeWrap&& sge_list, uint64_t remote_addr,
                      uint32_t rkey, void (*call_back)(void*),
                      void* call_back_arg,
                      void (*error_call_back)(void*, ibv_wc_status) = nullptr)
    requires(Opcode == IBV_WR_RDMA_READ || Opcode == IBV_WR_RDMA_WRITE)
      : XzIbSendWorkRequest(std::move(sge_list), call_back, call_back_arg,
                            error_call_back, remote_addr, rkey) {}

  XzIbSendWorkRequest(XzIbSendWorkRequest&& other) noexcept
      : GenerageCompleteRequest(other),
        send_wr_(std::move(other.send_wr_)),
        sge_wrap_(std::move(other.sge_wrap_)) {
    if (send_wr_) send_wr_->wr_id = reinterpret_cast<uint64_t>(this);
  }

  void SetSendFence()
    requires(Opcode == IBV_WR_SEND)
  {
    if (send_wr_) send_wr_->send_flags |= IBV_SEND_FENCE;
  }

 private:
  XzIbSendWorkRequest(XzIbMultiSgeWrap&& sge_list, void (*call_back)(void*),
                      void* call_back_arg,
                      void (*error_call_back)(void*, ibv_wc_status),
                      uint64_t remote_addr, uint32_t rkey)
      : GenerageCompleteRequest(call_back, call_back_arg, error_call_back),
        send_wr_(std::make_unique<ibv_send_wr>()),
        sge_wrap_(std::move(sge_list)) {
    send_wr_->num_sge = static_cast<uint32_t>(sge_wrap_.GetNumSge());
    send_wr_->sg_list = sge_wrap_.GetSgeListPtr();
    send_wr_->wr_id = reinterpret_cast<uint64_t>(this);
    send_wr_->opcode = Opcode;
    send_wr_->send_flags = IBV_SEND_SIGNALED;
    if constexpr (Opcode != IBV_WR_SEND) {
      send_wr_->wr.rdma.remote_addr = remote_addr;
      send_wr_->wr.rdma.rkey = rkey;
    }
  }

  std::unique_ptr<ibv_send_wr> send_wr_;
  XzIbMultiSgeWrap sge_wrap_;
};

template <ibv_wr_opcode Opcode>
class XzIbSendDoorbell {
 public:
  void AppendWork(XzIbSendWorkRequest<Opcode>& request);
  void SendDoorbell(const std::shared_ptr<XzQpState>& qp_state);

 private:
  ibv_send_wr* head_ = nullptr;
  ibv_send_wr* tail_ = nullptr;
  uint32_t num_wr_ = 0;
};

using XzIbvSendRequestWrap = XzIbSendWorkRequest<IBV_WR_SEND>;
using XzIbvRdmaReadRequestWrap = XzIbSendWorkRequest<IBV_WR_RDMA_READ>;
using XzIbvRdmaWriteRequestWrap = XzIbSendWorkRequest<IBV_WR_RDMA_WRITE>;
using XzIbMultiSendRequestWrap = XzIbSendDoorbell<IBV_WR_SEND>;
using MultiXzIbvRdmaReadRequestWrap = XzIbSendDoorbell<IBV_WR_RDMA_READ>;
using MultiXzIbvRdmaWriteRequestWrap = XzIbSendDoorbell<IBV_WR_RDMA_WRITE>;

}  // namespace spdk_env
