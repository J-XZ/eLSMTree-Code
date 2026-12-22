#include "xz_rpc_workers.h"
#include "spdk/env.h"
#include "thread_safe_printx.h"
#include <chrono>
#include <cstdlib>
#include <thread>

namespace spdk_env {

void HandleXzdkWcError(GenerageCompleteRequest* req, ibv_wc_status status) {
  if (req == nullptr || req->IsReusableReceive()) {
    return;
  }
  req->CallBackError(status);
}

}  // namespace spdk_env

namespace spdk_env {
void XzRpcWorker::operator()() {
  thread_safe_print::ThreadSafePrintLineToAllert(
      "XzRpcWorker has not implemented yet");
}

bool XzRpcWorker::IsBye() { return type_ == WorkerType::kBye; }

XzRpcWorker::~XzRpcWorker() = default;
XzRpcWorkerBye::~XzRpcWorkerBye() = default;

XzRpcWorkerBye::XzRpcWorkerBye() { type_ = WorkerType::kBye; }

int XzRpcWorkerCompleteQueueProcess::Poll(bool draining) {
  ibv_wc completions[64];
  const int count = ibv_poll_cq(complete_queue_, 64, completions);
  if (count < 0) return count;

  XzIbMultiReceiveRequestWrap reuse;
  int completed_sends = 0;
  for (int i = 0; i < count; ++i) {
    const auto& completion = completions[i];
    auto* req = reinterpret_cast<GenerageCompleteRequest*>(completion.wr_id);
    const bool receive = req->IsReusableReceive();
    if (receive) {
      --posted_receives_;
    } else {
      ++completed_sends;
    }
    try {
      if (completion.status == IBV_WC_SUCCESS) {
        if (!receive || !qp_state_->retired.load(std::memory_order_acquire)) {
          req->CallBack();
        }
      } else if (!receive) {
#ifdef ELSMTREE_HA_FA_TS
        NoteFaCqError();
#endif
        if (!draining) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "Completion error: ", ibv_wc_status_str(completion.status));
        }
        HandleXzdkWcError(req, completion.status);
      }
    } catch (const std::exception& e) {
      thread_safe_print::ThreadSafePrintLineToStdErr("XzR completion: ",
                                                     e.what());
    }
    if (receive && completion.status == IBV_WC_SUCCESS && !draining) {
      reuse.AppendWork(*static_cast<XzIbReceiveRequestWrap*>(req));
    }
  }
  if (completed_sends != 0) {
    qp_state_->pending_sends.fetch_sub(completed_sends,
                                       std::memory_order_relaxed);
  }
  if (!draining && !qp_state_->retired.load(std::memory_order_acquire)) {
    posted_receives_ += reuse.SendDoorbell(qp_state_->qp);
  }
  return count;
}

void XzRpcWorkerCompleteQueueProcess::operator()() {
  const bool retired = qp_state_->retired.load(std::memory_order_acquire);
  if (Poll(retired) < 0 && !retired) {
    thread_safe_print::ThreadSafePrintLineToStdErr("XzR poll CQ: ",
                                                   strerror(errno));
  }
}

bool XzRpcWorkerCompleteQueueProcess::RetireAndDrainOnPoller(
    std::chrono::steady_clock::time_point deadline) {
  qp_state_->retired.store(true);
  ibv_qp_attr attr{.qp_state = IBV_QPS_ERR};
  if (ibv_modify_qp(qp_state_->qp, &attr, IBV_QP_STATE) != 0) {
    ibv_qp_init_attr init{};
    if (ibv_query_qp(qp_state_->qp, &attr, IBV_QP_STATE, &init) != 0 ||
        attr.qp_state != IBV_QPS_ERR) {
      thread_safe_print::ThreadSafePrintLineToStdErr("XzDK cannot stop QP");
      return false;
    }
  }
  for (;;) {
    const int completed = Poll(true);
    if (completed == 0 && posted_receives_ == 0 &&
        qp_state_->pending_sends.load(std::memory_order_relaxed) == 0) {
      if (ibv_destroy_qp(qp_state_->qp) != 0) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
            "XzDK cannot destroy retired QP");
        return false;
      }
      qp_state_->qp = nullptr;
      return true;
    }
    if (completed < 0 || std::chrono::steady_clock::now() >= deadline) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "XzDK cannot drain retired CQ");
      return false;
    }
    if (completed == 0) std::this_thread::yield();
  }
}

XzRpcWorkerCompleteQueueProcess::~XzRpcWorkerCompleteQueueProcess() {
  if (qp_state_->qp != nullptr) {
    if (ibv_destroy_qp(qp_state_->qp) != 0) {
      thread_safe_print::ThreadSafePrintLineToStdErr("XzDK cannot destroy QP: ",
                                                     strerror(errno));
      for (auto& request : recv_requests_) request.release();
      for (auto& data : recv_data_) data.release();
      return;
    }
    qp_state_->qp = nullptr;
  }
  if (complete_queue_ != nullptr) ibv_destroy_cq(complete_queue_);
  if (recv_mr_ != nullptr && ibv_dereg_mr(recv_mr_) != 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "XzDK cannot deregister receive MR");
    return;
  }
  if (recv_buffer_ != nullptr) spdk_dma_free(recv_buffer_);
}

}  // namespace spdk_env
