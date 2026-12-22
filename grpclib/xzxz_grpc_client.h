#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/channel.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/async_unary_call.h>
#include <memory>
#include <thread>
#include <type_traits>
#include "../../BIND_NUMA.h"
#include "xz_grpc_retry.h"

class AsyncClientCallBase {
 public:
  virtual ~AsyncClientCallBase() = default;
  virtual void CallBack() {};

  auto Done() { is_done_.store(true, std::memory_order_release); }

  bool IsDone() const { return is_done_.load(std::memory_order_acquire); }

  auto Wait() {
    while (!is_done_.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
  }

 private:
  std::atomic<bool> is_done_{false};
};

template <typename ReplyType>
class AsyncClientCallBaseWithType : public AsyncClientCallBase {
 public:
  const ReplyType &GetReplyConstRef() { return rep_.reply; }

  void GetReplyMove(ReplyType &r) { r = std::move(rep_.reply); }

  grpc::Status *GetStatus() { return &rep_.status; }

  void TryCancel() { rep_.context.TryCancel(); }

  struct AsyncClientCallContextData {
    ReplyType reply;
    grpc::ClientContext context;
    XzGrpcPeerCancellation::Registration cancellation;
    grpc::Status status;
    std::unique_ptr<grpc::ClientAsyncResponseReader<ReplyType>> response_reader;
    void (*call_back_fn)(void *) = nullptr;
    void *call_back_arg          = nullptr;
  } rep_;  // NOLINT
};

template <typename ServiceType, int ChannelCnt>
class XzxzClient final {
 public:
  explicit XzxzClient(
    const std::string &address, int worker_thread_cnt = 1, std::vector<int> core_list = {},
    std::string worker_thread_name = "", int initial_reconnect_backoff_ms = 10000,
    int max_reconnect_backoff_ms = 100000
  )
      : peer_cancellation_(XzGrpcRegisterPeer(address)) {
    grpc::ChannelArguments channel_args;
    channel_args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
    channel_args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    channel_args.SetInt(GRPC_ARG_INITIAL_RECONNECT_BACKOFF_MS, initial_reconnect_backoff_ms);
    channel_args.SetInt(GRPC_ARG_MAX_RECONNECT_BACKOFF_MS, max_reconnect_backoff_ms);
    channel_args.SetInt(GRPC_ARG_MAX_SEND_MESSAGE_LENGTH, kXzGrpcMaxMessageBytes);
    channel_args.SetInt(GRPC_ARG_MAX_RECEIVE_MESSAGE_LENGTH, kXzGrpcMaxMessageBytes);

    for (int i = 0; i < ChannelCnt; ++i) {
      auto ch =
        grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), channel_args);
      channels_.push_back(ch);
      stub_list_.push_back(ServiceType::NewStub(ch));
    }

    worker_thread_cnt = std::max(worker_thread_cnt, 1);

    if (core_list.size() != worker_thread_cnt) {
      core_list.resize(worker_thread_cnt);
      for (auto &core : core_list) {
        core = -1;
      }
    }
    if (worker_thread_name.empty()) {
      worker_thread_name = "r_client_worker";
    }

    for (int i = 0; i < worker_thread_cnt; i++) {
      std::mutex tmp_mutex;
      bool workers_ok = false;
      std::condition_variable tmp_cv;

      completion_queues_.push_back(std::make_shared<grpc::CompletionQueue>());
      auto &cq = completion_queues_.back();
      workers_.push_back(std::make_unique<std::thread>([&, this, i]() {
        if (core_list[i] != -1) {
          cpu_set_t cpuset;
          CPU_ZERO(&cpuset);
          CPU_SET(core_list[i], &cpuset);
          pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
        } else {
          BIND_TO_NUMA_1();
        }
        {
          std::lock_guard<std::mutex> lock(tmp_mutex);
          workers_ok = true;
        }
        tmp_cv.notify_one();

        AsyncCompleteRpc(cq);
      }));

      {
        std::unique_lock<std::mutex> lock(tmp_mutex);
        tmp_cv.wait(lock, [&workers_ok] {
          return workers_ok;
        });
      }
    }
  }

  bool WaitUntilReady(std::chrono::system_clock::time_point deadline) const {
    for (const auto &ch : channels_) {
      if (!ch->WaitForConnected(deadline)) {
        return false;
      }
    }
    return true;
  }

  bool WaitUntilAnyReady(std::chrono::system_clock::time_point deadline) const {
    while (std::chrono::system_clock::now() < deadline) {
      for (const auto &ch : channels_) {
        if (ch->GetState(true) == GRPC_CHANNEL_READY) {
          return true;
        }
      }
      for (const auto &ch : channels_) {
        const auto slice =
          std::min(deadline, std::chrono::system_clock::now() + std::chrono::milliseconds(20));
        if (ch->WaitForConnected(slice)) {
          return true;
        }
      }
    }
    for (const auto &ch : channels_) {
      if (ch->GetState(false) == GRPC_CHANNEL_READY) {
        return true;
      }
    }
    return false;
  }

  void CancelActiveCalls() { peer_cancellation_.CancelActiveCalls(); }

  bool EnsureConnected(std::chrono::system_clock::time_point deadline) {
    for (auto &ch : channels_) {
      ch->GetState(true);
    }
    for (auto &ch : channels_) {
      if (!ch->WaitForConnected(deadline)) {
        return false;
      }
    }
    return true;
  }

  ~XzxzClient() {
    for (auto &cq : completion_queues_) {
      cq->Shutdown();
    }
    for (auto &worker : workers_) {
      worker->join();
    }
  }

  template <typename RequestType, typename ReplyType, typename CallFn>
  std::unique_ptr<AsyncClientCallBaseWithType<ReplyType>> CallSync(
    CallFn call_fn, const RequestType &request, XzGrpcAttemptOptions opts = {}
  ) {
    class SyncClientCall : public AsyncClientCallBaseWithType<ReplyType> {
     public:
      void CallBack() override { AsyncClientCallBase::Done(); }

      SyncClientCall(
        const RequestType &request, typename ServiceType::Stub *stub, CallFn call_fn,
        const XzGrpcAttemptOptions &opts, XzGrpcPeerCancellation &peer
      ) {
        auto &rep = AsyncClientCallBaseWithType<ReplyType>::rep_;
        XzGrpcApplyAttempt(&rep.context, opts);
        rep.cancellation.Bind(peer, rep.context);
        AsyncClientCallBaseWithType<ReplyType>::rep_.status = (stub->*call_fn)(
          &AsyncClientCallBaseWithType<ReplyType>::rep_.context, request,
          &AsyncClientCallBaseWithType<ReplyType>::rep_.reply
        );
        rep.cancellation.Reset();
      }
    };

    return std::make_unique<SyncClientCall>(
      request, GetNextStub<ChannelCnt>(), call_fn, opts, peer_cancellation_
    );
  }

  template <typename RequestType, typename ReplyType, typename CallFn>
  std::unique_ptr<AsyncClientCallBaseWithType<ReplyType>> CallAsync(
    CallFn call_fn, const RequestType &request, void (*call_back_fn)(void *) = nullptr,
    void *call_back_arg = nullptr, XzGrpcAttemptOptions opts = {}
  ) {
    class AsyncClientCall : public AsyncClientCallBaseWithType<ReplyType> {
     public:
      void CallBack() override {
        AsyncClientCallBaseWithType<ReplyType>::rep_.cancellation.Reset();
        if (AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn != nullptr) {
          (*AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn)(
            AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_arg
          );
        }
        AsyncClientCallBase::Done();
      }

      AsyncClientCall(
        void (*call_back_fn)(void *), void *call_back_arg, const RequestType &request,
        typename ServiceType::Stub *stub, CallFn call_fn, grpc::CompletionQueue *cq,
        const XzGrpcAttemptOptions &opts, XzGrpcPeerCancellation &peer
      ) {
        auto &rep = AsyncClientCallBaseWithType<ReplyType>::rep_;
        XzGrpcApplyAttempt(&rep.context, opts);
        rep.cancellation.Bind(peer, rep.context);
        AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn  = call_back_fn;
        AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_arg = call_back_arg;
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader =
          (stub->*call_fn)(&AsyncClientCallBaseWithType<ReplyType>::rep_.context, request, cq);
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader->StartCall();
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader->Finish(
          &AsyncClientCallBaseWithType<ReplyType>::rep_.reply,
          &AsyncClientCallBaseWithType<ReplyType>::rep_.status, this
        );
      }
    };

    return std::make_unique<AsyncClientCall>(
      call_back_fn, call_back_arg, request, GetNextStub<ChannelCnt>(), call_fn,
      GetNextCq<ChannelCnt>(), opts, peer_cancellation_
    );
  }

  template <typename RequestType, typename ReplyType, typename CallFn>
  void CallAsyncFireAndForget(
    CallFn call_fn, const RequestType &request, void (*call_back_fn)(void *) = nullptr,
    void *call_back_arg = nullptr, XzGrpcAttemptOptions opts = {}
  ) {
    class AsyncClientCall : public AsyncClientCallBaseWithType<ReplyType> {
     public:
      void CallBack() override {
        AsyncClientCallBaseWithType<ReplyType>::rep_.cancellation.Reset();
        if (AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn != nullptr) {
          (*AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn)(
            AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_arg
          );
        }
        AsyncClientCallBase::Done();
        delete this;
      }

      AsyncClientCall(
        void (*call_back_fn)(void *), void *call_back_arg, RequestType request,
        typename ServiceType::Stub *stub, CallFn call_fn, grpc::CompletionQueue *cq,
        const XzGrpcAttemptOptions &opts, XzGrpcPeerCancellation &peer
      )
          : request_(std::move(request)) {
        auto &rep = AsyncClientCallBaseWithType<ReplyType>::rep_;
        XzGrpcApplyAttempt(&rep.context, opts);
        rep.cancellation.Bind(peer, rep.context);
        AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_fn  = call_back_fn;
        AsyncClientCallBaseWithType<ReplyType>::rep_.call_back_arg = call_back_arg;
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader =
          (stub->*call_fn)(&AsyncClientCallBaseWithType<ReplyType>::rep_.context, request_, cq);
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader->StartCall();
        AsyncClientCallBaseWithType<ReplyType>::rep_.response_reader->Finish(
          &AsyncClientCallBaseWithType<ReplyType>::rep_.reply,
          &AsyncClientCallBaseWithType<ReplyType>::rep_.status, this
        );
      }

     private:
      RequestType request_;
    };

    new AsyncClientCall(
      call_back_fn, call_back_arg, request, GetNextStub<ChannelCnt>(), call_fn,
      GetNextCq<ChannelCnt>(), opts, peer_cancellation_
    );
  }

  template <typename RequestType, typename ReplyType, typename CallFn>
  void CallAsyncCallback(
    CallFn call_fn, const RequestType &request,
    std::function<void(const grpc::Status &, const ReplyType &)> callback,
    XzGrpcAttemptOptions opts = {}
  ) {
    class AsyncClientCall : public AsyncClientCallBaseWithType<ReplyType> {
     public:
      void CallBack() override {
        auto &rep = AsyncClientCallBaseWithType<ReplyType>::rep_;
        rep.cancellation.Reset();
        if (callback_) {
          callback_(rep.status, rep.reply);
        }
        AsyncClientCallBase::Done();
        delete this;
      }

      AsyncClientCall(
        std::function<void(const grpc::Status &, const ReplyType &)> callback, RequestType request,
        typename ServiceType::Stub *stub, CallFn call_fn, grpc::CompletionQueue *cq,
        const XzGrpcAttemptOptions &opts, XzGrpcPeerCancellation &peer
      )
          : request_(std::move(request)), callback_(std::move(callback)) {
        auto &rep = AsyncClientCallBaseWithType<ReplyType>::rep_;
        XzGrpcApplyAttempt(&rep.context, opts);
        rep.cancellation.Bind(peer, rep.context);
        rep.response_reader = (stub->*call_fn)(&rep.context, request_, cq);
        rep.response_reader->StartCall();
        rep.response_reader->Finish(&rep.reply, &rep.status, this);
      }

     private:
      RequestType request_;
      std::function<void(const grpc::Status &, const ReplyType &)> callback_;
    };

    new AsyncClientCall(
      std::move(callback), request, GetNextStub<ChannelCnt>(), call_fn, GetNextCq<ChannelCnt>(),
      opts, peer_cancellation_
    );
  }

  void AsyncCompleteRpc(const std::shared_ptr<grpc::CompletionQueue> &cq) {
    void *tag    = nullptr;
    bool ok      = false;
    auto *cq_ptr = cq.get();
    while (cq_ptr->Next(&tag, &ok)) {
      auto *async_call = static_cast<AsyncClientCallBase *>(tag);
      async_call->CallBack();
    }
  }

  template <int ChannelCnt1>
  inline typename std::enable_if<ChannelCnt1 == 1, typename ServiceType::Stub *>::type
  GetNextStub() {
    return stub_list_[0].get();
  }

  template <int ChannelCnt1>
  inline typename std::enable_if<ChannelCnt1 != 1, typename ServiceType::Stub *>::type
  GetNextStub() {
    const size_t n = stub_list_.size();
    const size_t start =
      static_cast<size_t>(which_client_channel_.fetch_add(1, std::memory_order_relaxed)) % n;
    for (size_t i = 0; i < n; ++i) {
      const size_t idx = (start + i) % n;
      const auto state = channels_[idx]->GetState(false);
      if (state == GRPC_CHANNEL_READY || state == GRPC_CHANNEL_IDLE) {
        return stub_list_[idx].get();
      }
    }
    return stub_list_[start].get();
  }

  template <int ChannelCnt1>
  inline typename std::enable_if<ChannelCnt1 == 1, grpc::CompletionQueue *>::type GetNextCq() {
    return completion_queues_[0].get();
  }

  template <int ChannelCnt1>
  inline typename std::enable_if<ChannelCnt1 != 1, grpc::CompletionQueue *>::type GetNextCq() {
    return completion_queues_[which_cq_.fetch_add(1) % completion_queues_.size()].get();
  }

 private:
  friend struct XzxzClientChannelTestPeer;

  XzGrpcPeerCancellation &peer_cancellation_;
  std::vector<std::shared_ptr<grpc::Channel>> channels_;
  std::vector<std::unique_ptr<typename ServiceType::Stub>> stub_list_;
  std::atomic<int> which_client_channel_{0};

  std::vector<std::shared_ptr<grpc::CompletionQueue>> completion_queues_;
  std::vector<std::unique_ptr<std::thread>> workers_;

  std::atomic<int> which_cq_{0};
};

#define XZ_GRPC_ASYNC_CALL(client, func, arg)                          \
  (client)->CallAsync<func##Arg, func##Reply>(                         \
    &XzxzServiceTest::Stub::PrepareAsync##func, arg, nullptr, nullptr, \
    {std::chrono::system_clock::now() + kXzGrpcDefaultTimeout}         \
  )

#define XZ_GRPC_ASYNC_CALL_NO_DEADLINE(client, func, arg) \
  (client)->CallAsync<func##Arg, func##Reply>(&XzxzServiceTest::Stub::PrepareAsync##func, arg)

#define XZ_GRPC_SYNC_CALL(client, func, arg) \
  (client)->CallSync<func##Arg, func##Reply>(&XzxzServiceTest::Stub::func, arg)
