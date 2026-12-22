#pragma once

#include "distributed_env_util/xz_rpc_workers.h"
#include <atomic>
#include <boost/lockfree/queue.hpp>
#include <cstdint>
#include <mutex>
#include <sys/types.h>
#include <vector>
#include "db/test_defines.h"

namespace spdk_env {
class XzDK;

enum WhichClass : uint8_t { kNoClass = 10 };

class XzDKClient {
 public:
  class Memory {
   public:
    friend class XzDK;
    friend class XzDKClient;
    char* data = nullptr;
    uint64_t size = 0;
    uint64_t lkey = 0;
    void* item = nullptr;
    WhichClass which_class = kNoClass;

    Memory() = default;
    Memory(char* data, uint64_t size, uint64_t lkey, struct ibv_mr* mr)
        : data(data), size(size), lkey(lkey), mr_(mr) {}
    [[nodiscard]] uint32_t GetRKey() const {
      return mr_ != nullptr ? mr_->rkey : 0;
    }
    [[nodiscard]] uint32_t GetLKey() const {
      return mr_ != nullptr ? mr_->lkey : lkey;
    }
    [[nodiscard]] ibv_mr* GetMr() const { return mr_; }
    void SetMr(ibv_mr* mr) { mr_ = mr; }

   private:
    struct ibv_mr* mr_ = nullptr;
  };

  bool Retired() const { return qp_state_->retired.load(); }

  explicit XzDKClient(std::shared_ptr<XzQpState> qp_state)
      : qp_state_(std::move(qp_state)) {}

  static XzIbvSendRequestWrap BuildOneSendRequest(
      const Memory& memory, void (*call_back)(void*), void* call_back_arg,
      void (*error_call_back)(void*, ibv_wc_status) = nullptr);

  static XzIbvRdmaReadRequestWrap BuildOneRdmaReadRequest(
      const Memory& memory, uint64_t offset, uint64_t size, uint32_t rkey,
      void (*call_back)(void*), void* call_back_arg,
      void (*error_call_back)(void*, ibv_wc_status) = nullptr);

  static XzIbvRdmaWriteRequestWrap BuildOneRdmaWriteRequest(
      const Memory& memory, uint64_t offset, uint64_t size, uint32_t rkey,
      void (*call_back)(void*), void* call_back_arg,
      void (*error_call_back)(void*, ibv_wc_status) = nullptr);

  void SendRequest(std::vector<XzIbvSendRequestWrap>& requests);
  void SendRequest(std::vector<XzIbvRdmaReadRequestWrap>& requests);
  void SendRequest(std::vector<XzIbvRdmaWriteRequestWrap>& requests);

 private:
  std::shared_ptr<XzQpState> qp_state_;
};

class ReadTaskContext {
 public:
  class ReadRequestContext {
   public:
    TEST_OP_W_BK_W(std::chrono::high_resolution_clock::time_point start_time;)
    friend class ReadTaskContext;
    enum ContextType : std::uint8_t {
      kReadRequest = 0,
      kWriteOkRequest = 1,
      kIoFailedRequest = 2,
      kFreeBufferRequest = 3,
    };

    enum ReadState : int8_t {
      kReadPending = 0,
      kReadOk = 1,
      kReadFailed = -1,
    };

    explicit ReadRequestContext(int cnt)
        : type_(kReadRequest),
          cnt_(cnt),
          is_ok_(new std::atomic<int8_t>[cnt]),
          pending_io_cnt_(cnt) {
      for (int i = 0; i < cnt; ++i) {
        is_ok_[i].store(kReadPending, std::memory_order_relaxed);
      }
    }

    ReadRequestContext(ContextType type, std::vector<uint64_t> signal_addrs,
                       std::string return_to)
        : type_(type),
          each_read_elem_remote_signal_addr_(std::move(signal_addrs)),
          return_to_(std::move(return_to)) {}

    ReadRequestContext(std::string peer, uint64_t token, uint32_t lkey)
        : type_(kFreeBufferRequest),
          lkey_(lkey),
          return_to_(std::move(peer)),
          free_token_(token) {}

    ContextType GetContextType() const { return type_; }

    void SetEachReadElemSize(std::vector<int>&& each_read_elem_size) {
      each_read_elem_size_ = std::move(each_read_elem_size);
    }
    void SetEachReadElemRemoteBuffer(
        std::vector<uint64_t>&& each_read_elem_remote_buffer) {
      each_read_elem_remote_buffer_ = std::move(each_read_elem_remote_buffer);
    }
    void SetEachReadElemRemoteSignalAddr(
        std::vector<uint64_t>&& each_read_elem_remote_signal_addr) {
      each_read_elem_remote_signal_addr_ =
          std::move(each_read_elem_remote_signal_addr);
    }
    ~ReadRequestContext() { delete[] is_ok_; }

    void CompleteSegments(int first, int count, ReadState state) {
      for (int i = first + count - 1; i >= first; --i) {
        is_ok_[i].store(state, std::memory_order_release);
      }
      if (state == kReadFailed) {
        has_any_failed_.store(true, std::memory_order_release);
      }
      pending_io_cnt_.fetch_sub(count, std::memory_order_acq_rel);
    }

    void ProcessReadRequest(int* last_ok, int* current_ok) {
      *last_ok = current_ok_;
      while (!failure_notified_ && current_ok_ < cnt_ - 1 &&
             is_ok_[current_ok_ + 1].load(std::memory_order_acquire) ==
                 kReadOk) {
        ++current_ok_;
      }
      *current_ok = current_ok_;
    }

    std::vector<uint64_t> TakeFailedSignalAddrs() {
      if (failure_notified_ || current_ok_ == cnt_ - 1 ||
          (!has_any_failed_.load(std::memory_order_acquire) &&
           is_ok_[current_ok_ + 1].load(std::memory_order_acquire) !=
               kReadFailed)) {
        return {};
      }
      failure_notified_ = true;
      return {each_read_elem_remote_signal_addr_.begin() + current_ok_ + 1,
              each_read_elem_remote_signal_addr_.end()};
    }

    bool ReadyToRelease() const {
      return (failure_notified_ || current_ok_ == cnt_ - 1) &&
             pending_io_cnt_.load(std::memory_order_acquire) == 0;
    }

    void SetReturnTo(const std::string& return_to) { return_to_ = return_to; }
    [[nodiscard]] const std::string& GetReturnTo() const { return return_to_; }
    void SetLkey(uint32_t lkey) { this->lkey_ = lkey; }
    [[nodiscard]] uint32_t GetLkey() const { return lkey_; }

    uint64_t processed_bytes = 0;

    XzDKClient::Memory prefetch_buffer;

    TEST_NVMEOF_RW_BK_W(
        std::chrono::high_resolution_clock::time_point start_time;)

   private:
    const ContextType type_;
    const int cnt_ = 0;
    std::atomic<int8_t>* is_ok_ = nullptr;
    std::atomic<int> pending_io_cnt_{0};
    std::atomic<bool> has_any_failed_{false};
    bool failure_notified_ = false;
    std::vector<int> each_read_elem_size_;
    std::vector<uint64_t> each_read_elem_remote_buffer_;
    std::vector<uint64_t> each_read_elem_remote_signal_addr_;
    int current_ok_ = -1;

    uint32_t lkey_ = 0;

    std::string return_to_;
    uint64_t free_token_ = 0;
  };

  void RegisterReadRequestContext(ReadRequestContext* read_request_context) {
    read_requests_context_queue_.push(read_request_context);
  }
  bool QueueEmpty() const { return read_requests_context_queue_.empty(); }
  void Process(XzDK* xzdk);

 private:
  boost::lockfree::queue<ReadRequestContext*> read_requests_context_queue_{
      2048};
};

// extern thread_local ReadTaskContext read_task_context;
extern thread_local std::vector<ReadTaskContext> read_task_context_list;

class XzRpcWhileThreadWorkRequests {
 public:
  void AddWorkRequest(XzRpcWorker* work) { worker_requests_.push(work); }

  boost::lockfree::queue<XzRpcWorker*>* GetWorkerRequestsPtr() {
    return &worker_requests_;
  }

  ~XzRpcWhileThreadWorkRequests() {
    XzRpcWorker* work = nullptr;
    while (worker_requests_.pop(work)) {
      delete work;
    }
  }

 private:
  boost::lockfree::queue<XzRpcWorker*> worker_requests_{2048};
};

void XzRpcWhileThread(int core, XzRpcWhileThreadWorkRequests* command_queue,
                      XzDK* xz_dk);

}  // namespace spdk_env
