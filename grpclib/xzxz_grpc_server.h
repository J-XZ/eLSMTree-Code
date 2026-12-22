#pragma once

#include <google/protobuf/message.h>
#include <concepts>
#include <functional>
#include <grpcpp/completion_queue.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/impl/codegen/completion_queue.h>
#include <grpcpp/impl/codegen/server_context.h>
#include <grpcpp/impl/codegen/status.h>
#include <sched.h>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <thread>
#include "../BIND_NUMA.h"
#include "xz_grpc_retry.h"
#include "xzxz.pb.h"

class RpcAdmission {
 public:
  bool Enter() {
    auto n = state_.load();
    while (n < closed) {
      if (state_.compare_exchange_weak(n, n + 1)) {
        return true;
      }
    }
    return false;
  }

  void Leave() {
    if (state_.fetch_sub(1) == closed + 1) {
      state_.notify_all();
    }
  }

  void Freeze() { state_.fetch_or(closed); }

  bool Frozen() const { return state_.load() >= closed; }

  bool Drained() const { return state_.load() == closed; }

  void Drain() {
    for (auto n = state_.load(); n != closed; n = state_.load()) {
      state_.wait(n);
    }
  }

 private:
  static constexpr uint64_t closed = uint64_t{1} << 63;
  std::atomic<uint64_t> state_{0};
};

class CallData {
 public:
  inline explicit CallData(grpc::ServerCompletionQueue *cq) : cq_(cq) {};

  inline void SetFinish() { status_ = kFinish; }

  virtual ~CallData() {
    if (admission_) {
      admission_->Leave();
    }
    if (queue_lifetime_) {
      queue_lifetime_->Leave();
    }
  }

  void Start(RpcAdmission *lifetime) {
    if (lifetime && !lifetime->Enter()) {
      delete this;
      return;
    }
    queue_lifetime_ = lifetime;
    Proceed();
  }

  bool Enter(RpcAdmission &gate) {
    if (!gate.Enter()) {
      return false;
    }
    admission_ = &gate;
    return true;
  }

  virtual void Proceed() = 0;

 protected:
  RpcAdmission *queue_lifetime_ = nullptr;
  RpcAdmission *admission_      = nullptr;

  enum CallStatus { kCreate, kProcess, kFinish };

  std::atomic<CallStatus> status_{kCreate};  // NOLINT

  grpc::ServerContext ctx_;          // NOLINT
  grpc::ServerCompletionQueue *cq_;  // NOLINT
};

struct XzGrpcDeferredCallState {
  std::mutex mutex;
  std::function<void()> finish;
  bool process_returned     = false;
  bool completion_requested = false;
  bool finish_started       = false;

  void Complete() {
    std::lock_guard<std::mutex> lock(mutex);
    completion_requested = true;
    StartFinishIfReady();
  }

  void MarkProcessReturned() {
    std::lock_guard<std::mutex> lock(mutex);
    process_returned = true;
    StartFinishIfReady();
  }

  void Cancel() {
    std::lock_guard<std::mutex> lock(mutex);
    finish = nullptr;
  }

 private:
  void StartFinishIfReady() {
    if (process_returned && completion_requested && !finish_started && finish) {
      finish_started = true;
      finish();
    }
  }
};

class XzGrpcDeferredCompletion {
 public:
  explicit XzGrpcDeferredCompletion(std::shared_ptr<XzGrpcDeferredCallState> state)
      : state_(std::move(state)) {}

  XzGrpcDeferredCompletion(XzGrpcDeferredCompletion &&) noexcept            = default;
  XzGrpcDeferredCompletion &operator=(XzGrpcDeferredCompletion &&) noexcept = default;
  XzGrpcDeferredCompletion(const XzGrpcDeferredCompletion &)                = delete;
  XzGrpcDeferredCompletion &operator=(const XzGrpcDeferredCompletion &)     = delete;

  void operator()() {
    auto state = std::move(state_);
    if (state) {
      state->Complete();
    }
  }

 private:
  std::shared_ptr<XzGrpcDeferredCallState> state_;
};

template <
  typename Derived, typename RequestType, typename ResponseType, typename ServiceName,
  typename ServiceType>
class CallHandler : public CallData {
 public:
  CallHandler(
    ServiceType *service, grpc::ServerCompletionQueue *cq, void *context,
    void (ServiceType::*rpcMethod)(
      ::grpc::ServerContext *, RequestType *, ::grpc::ServerAsyncResponseWriter<ResponseType> *,
      ::grpc::CompletionQueue *, ::grpc::ServerCompletionQueue *, void *
    ),
    bool defer_finish = false
  )
      : CallData(cq),
        responder_(&ctx_),
        service_(service),
        context_(context),
        rpcMethod_(rpcMethod),
        deferred_state_(defer_finish ? std::make_shared<XzGrpcDeferredCallState>() : nullptr) {}

  ~CallHandler() override {
    if (deferred_state_) {
      deferred_state_->Cancel();
    }
  }

  // kCreate publishes `this` to the completion queue, after which any worker
  // thread may run the whole call and delete it. Callers must therefore only
  // reach this on a fully constructed object: calling it from a constructor
  // lets Derived's vtable store land in memory the queue already freed, which
  // overwrites tcmalloc's free-list link with a vtable address.
  void Proceed() override {
    if (status_ == kCreate) {
      status_ = kProcess;
      (service_->*rpcMethod_)(&ctx_, &request_, &responder_, cq_, cq_, this);
    } else if (status_ == kProcess) {
      status_ = kFinish;
      (new Derived(service_, cq_, context_))->Start(queue_lifetime_);
      if (deferred_state_) {
        if constexpr (requires(Derived &derived, XzGrpcDeferredCompletion completion) {
                        derived.DoRpcDeferred(std::move(completion));
                      }) {
          deferred_state_->finish = [this] {
            FinishResponse();
          };
          static_cast<Derived *>(this)->DoRpcDeferred(XzGrpcDeferredCompletion(deferred_state_));
          deferred_state_->MarkProcessReturned();
        } else {
          std::abort();
        }
      } else {
        static_cast<Derived *>(this)->DoRpc_();
        FinishResponse();
      }
    } else {
      delete this;
    }
  }

 protected:
  bool Admit(RpcAdmission &gate, XzGrpcDeferredCompletion *completion = nullptr) {
    if (Enter(gate)) {
      return true;
    }
    rpc_status_ = grpc::Status(grpc::StatusCode::UNAVAILABLE, "DB closing");
    if (completion) {
      (*completion)();
    }
    return false;
  }

  RequestType request_;    // NOLINT
  ResponseType response_;  // NOLINT
  grpc::Status rpc_status_ = grpc::Status::OK;
  grpc::ServerAsyncResponseWriter<ResponseType> responder_;  // NOLINT
  ServiceType *service_;                                     // NOLINT
  void *const context_;
  void (ServiceType::*rpcMethod_)(                           // NOLINT
      ::grpc::ServerContext *, RequestType *,
      ::grpc::ServerAsyncResponseWriter<ResponseType> *,
      ::grpc::CompletionQueue *, ::grpc::ServerCompletionQueue *,
      void *);

 private:
  void FinishResponse() { responder_.Finish(response_, rpc_status_, this); }

  std::shared_ptr<XzGrpcDeferredCallState> deferred_state_;
};

template <typename ServerType, typename... Args>
class XzxzServer final {
 public:
  explicit XzxzServer(void *context) : context_(context) {
    static_assert(sizeof...(Args) > 0, "Args must have at least one element");
  }

  ~XzxzServer() {
    // A cancelled transport can be gone while its handler still owes Finish().
    // Keep polling until every posted Request (including deferred replies)
    // has delivered its final tag. No new receivers are needed during shutdown.
    queue_lifetime_.Freeze();
    server_->Shutdown();
    queue_lifetime_.Drain();

    for (auto &cq : completion_queues_) {
      cq->Shutdown();
    }

    for (auto &worker : workers_) {
      worker->join();
    }
  }

  grpc::Server *Run(
    const std::string &server_address, int worker_thread_cnt = 0, std::vector<int> core_list = {},
    std::string worker_thread_name = "", bool shared_completion_queue = false,
    bool delay_registration = false
  ) {
    delay_registration_ = delay_registration;
    if (worker_thread_cnt == 0) {
      worker_thread_cnt = 1;
    }

    if (core_list.size() != worker_thread_cnt) {
      core_list.resize(worker_thread_cnt);
      for (auto &core : core_list) {
        core = -1;
      }
    }

    if (worker_thread_name.empty()) {
      worker_thread_name = "rsw";
    }

    grpc::ServerBuilder builder;
    if (!server_address.empty()) {
      builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
    }
    builder.SetMaxSendMessageSize(kXzGrpcMaxMessageBytes);
    builder.SetMaxReceiveMessageSize(kXzGrpcMaxMessageBytes);

    builder.RegisterService(&service_);

    if (!shared_completion_queue) {
      completion_queues_.reserve(worker_thread_cnt);
      for (int i = 0; i < worker_thread_cnt; i++) {
        completion_queues_.emplace_back(builder.AddCompletionQueue());
      }
    } else {
      completion_queues_.emplace_back(builder.AddCompletionQueue());
    }
    const auto worker_cq_count = completion_queues_.size();
    constexpr bool has_read_cq = (IsDedicatedReadHandler<Args>() || ...);
    if constexpr (has_read_cq) {
      completion_queues_.emplace_back(builder.AddCompletionQueue());
    }
    server_ = builder.BuildAndStart();
    if (!server_) {
      std::cerr << "Cannot listen on " << server_address << std::endl;
      std::abort();
    }

    {
      std::stringstream ss;
      ss << "server listening on " << server_address << "\n";
      std::cout << ss.str() << std::flush;
    }

    for (int i = 0; i < worker_thread_cnt; i++) {
      workers_.emplace_back(
        std::make_unique<std::thread>(
          &XzxzServer::HandleRpcs_<false>, this, completion_queues_[i % worker_cq_count],
          core_list[i], worker_thread_name
        )
      );
      if constexpr (has_read_cq) {
        workers_.emplace_back(
          std::make_unique<std::thread>(
            &XzxzServer::HandleRpcs_<true>, this, completion_queues_.back(), core_list[i],
            "grpc_get"
          )
        );
      }
    }
    return server_.get();
  }

  template <bool Control, typename... Initial>
  void RegisterHandlers() {
    auto add = [this]<typename Handler> {
      if constexpr ((std::same_as<Handler, Initial> || ...) == Control) {
        auto &cq = IsDedicatedReadHandler<Handler>() ? completion_queues_.back()
                                                     : completion_queues_.front();
        (new Handler(&service_, cq.get(), context_))->Start(&queue_lifetime_);
      }
    };
    for (size_t i = 0; i < workers_.size() / (1 + (IsDedicatedReadHandler<Args>() || ...)); ++i) {
      (add.template operator()<Args>(), ...);
    }
  }

 private:
  RpcAdmission queue_lifetime_;
  bool delay_registration_ = false;

  template <typename Handler>
  static constexpr bool IsDedicatedReadHandler() {
    if constexpr (requires {
                    { Handler::UsesDedicatedReadCq() } -> std::convertible_to<bool>;
                  }) {
      return Handler::UsesDedicatedReadCq();
    }
    return false;
  }

  template <bool DedicatedRead>
  void HandleRpcs_(
    const std::shared_ptr<grpc::ServerCompletionQueue> &cq, int core,
    const std::string &worker_thread_name
  ) {
    if (core >= 0) {
      cpu_set_t cpuset;
      CPU_ZERO(&cpuset);
      CPU_SET(core, &cpuset);
      pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    } else {
      BIND_TO_NUMA_1();
    }
    pthread_setname_np(pthread_self(), worker_thread_name.c_str());

    auto *cq_ptr          = cq.get();

    auto register_handler = [this, cq_ptr]<typename Handler> {
      if constexpr (IsDedicatedReadHandler<Handler>() == DedicatedRead) {
        (new Handler(&service_, cq_ptr, context_))->Start(&queue_lifetime_);
      }
    };
    if (!delay_registration_) {
      (register_handler.template operator()<Args>(), ...);
    }

    void *tag = nullptr;
    bool ok   = false;
    while (cq_ptr->Next(&tag, &ok)) {
      auto *t = static_cast<CallData *>(tag);
      if (!ok) {
        t->SetFinish();
      }
      t->Proceed();
    }
  }

  void *const context_;
  std::vector<std::shared_ptr<grpc::ServerCompletionQueue>> completion_queues_;
  std::shared_ptr<grpc::Server> server_;
  ServerType service_;

  std::vector<std::unique_ptr<std::thread>> workers_;
};

#define DEFINE_CALL_HANDLER(                                                              \
  CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, REQUEST_FUNC, IMPLEMENTATION, ...       \
)                                                                                         \
  class CLASS_NAME                                                                        \
      : public CallHandler<                                                               \
          CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, SERVICE_TYPE::AsyncService> {   \
   public:                                                                                \
    static constexpr bool UsesDedicatedReadCq() { return bool{__VA_ARGS__}; }             \
                                                                                          \
    CLASS_NAME(                                                                           \
      SERVICE_TYPE::AsyncService *service, grpc::ServerCompletionQueue *cq, void *context \
    )                                                                                     \
        : CallHandler(service, cq, context, &SERVICE_TYPE::AsyncService::REQUEST_FUNC) {} \
                                                                                          \
    void DoRpc_() { IMPLEMENTATION }                                                      \
  };

#define DEFINE_DEFERRED_CALL_HANDLER(                                                           \
  CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, REQUEST_FUNC, IMPLEMENTATION, ...             \
)                                                                                               \
  class CLASS_NAME                                                                              \
      : public CallHandler<                                                                     \
          CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, SERVICE_TYPE::AsyncService> {         \
   public:                                                                                      \
    static constexpr bool UsesDedicatedReadCq() { return bool{__VA_ARGS__}; }                   \
                                                                                                \
    CLASS_NAME(                                                                                 \
      SERVICE_TYPE::AsyncService *service, grpc::ServerCompletionQueue *cq, void *context       \
    )                                                                                           \
        : CallHandler(service, cq, context, &SERVICE_TYPE::AsyncService::REQUEST_FUNC, true) {} \
                                                                                                \
    void DoRpc_() {}                                                                            \
    void DoRpcDeferred(XzGrpcDeferredCompletion completion) { IMPLEMENTATION }                  \
  };

#define AUTO_DEFINE_DEFERRED_CALL_HANDLER(ACTION, IMPLEMENTATION, ...)          \
  DEFINE_DEFERRED_CALL_HANDLER(                                                 \
    Call##ACTION, ACTION##Arg, ACTION##Reply, XzxzServiceTest, Request##ACTION, \
    IMPLEMENTATION __VA_OPT__(, ) __VA_ARGS__                                   \
  )

#define DEFINE_CALL_HANDLER_WITH_ARG(                                                     \
  CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, REQUEST_FUNC, IMPLEMENTATION, TYPE      \
)                                                                                         \
  class CLASS_NAME                                                                        \
      : public CallHandler<                                                               \
          CLASS_NAME, ARG_TYPE, REPLY_TYPE, SERVICE_TYPE, SERVICE_TYPE::AsyncService> {   \
   public:                                                                                \
    CLASS_NAME(                                                                           \
      SERVICE_TYPE::AsyncService *service, grpc::ServerCompletionQueue *cq, void *context \
    )                                                                                     \
        : CallHandler(service, cq, context, &SERVICE_TYPE::AsyncService::REQUEST_FUNC) {} \
                                                                                          \
    void DoRpc_() {                                                                       \
      auto arg = static_cast<TYPE>(this->context_);                                       \
      IMPLEMENTATION                                                                      \
    }                                                                                     \
  };

#define AUTO_DEFINE_CALL_HANDLER_WITH_ARG(ACTION, IMPLEMENTATION, TYPE)                         \
  DEFINE_CALL_HANDLER_WITH_ARG(                                                                 \
    Call##ACTION, ACTION##Arg, ACTION##Reply, XzxzServiceTest, Request##ACTION, IMPLEMENTATION, \
    TYPE                                                                                        \
  )

#define AUTO_DEFINE_CALL_HANDLER(ACTION, IMPLEMENTATION)                                       \
  DEFINE_CALL_HANDLER(                                                                         \
    Call##ACTION, ACTION##Arg, ACTION##Reply, XzxzServiceTest, Request##ACTION, IMPLEMENTATION \
  )

#define AUTO_DEFINE_DEDICATED_READ_CALL_HANDLER(ACTION, IMPLEMENTATION)                         \
  DEFINE_CALL_HANDLER(                                                                          \
    Call##ACTION, ACTION##Arg, ACTION##Reply, XzxzServiceTest, Request##ACTION, IMPLEMENTATION, \
    true                                                                                        \
  )
