#include "xzxz_grpc_client.h"
#include "xzxz_grpc_server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <set>
#include <thread>

#include "gtest/gtest.h"
#include "xzxz.grpc.pb.h"

struct XzxzClientChannelTestPeer {
  static int CountInState(const XzxzClient<XzxzServiceTest, 4>& client,
                          grpc_connectivity_state state) {
    return std::count_if(client.channels_.begin(), client.channels_.end(),
                         [state](const auto& channel) {
                           return channel->GetState(false) == state;
                         });
  }
};

namespace {

using namespace std::chrono_literals;

struct ReadCqTestState {
  std::promise<std::thread::id> shared_worker;
  std::shared_future<void> release_shared_worker;
  std::mutex mutex;
  std::thread::id read_worker;
  std::string read_worker_name;
};

AUTO_DEFINE_CALL_HANDLER(EmptyTest, {
  auto* state = static_cast<ReadCqTestState*>(context_);
  state->shared_worker.set_value(std::this_thread::get_id());
  state->release_shared_worker.wait_for(10s);
});

AUTO_DEFINE_DEDICATED_READ_CALL_HANDLER(Get, {
  auto* state = static_cast<ReadCqTestState*>(context_);
  char name[16]{};
  pthread_getname_np(pthread_self(), name, sizeof(name));
  std::lock_guard<std::mutex> lock(state->mutex);
  state->read_worker = std::this_thread::get_id();
  state->read_worker_name = name;
  response_.set_value(ctx_.peer());
});

struct DeferredRpcState {
  std::mutex mutex;
  std::condition_variable cv;
  std::function<void()> completion;
  int put_calls = 0;
  int put_destructions = 0;
  int delete_calls = 0;
  bool complete_immediately = false;
};

std::shared_ptr<DeferredRpcState> SharedDeferredState() {
  static auto state = std::make_shared<DeferredRpcState>();
  return state;
}

void ResetDeferredState(const std::shared_ptr<DeferredRpcState>& state) {
  std::lock_guard<std::mutex> lock(state->mutex);
  state->completion = nullptr;
  state->put_calls = 0;
  state->put_destructions = 0;
  state->delete_calls = 0;
  state->complete_immediately = false;
}

class DeferredPut
    : public CallHandler<DeferredPut, PutArg, PutReply, XzxzServiceTest,
                         XzxzServiceTest::AsyncService> {
 public:
  DeferredPut(XzxzServiceTest::AsyncService* service,
              grpc::ServerCompletionQueue* cq, void* context)
      : CallHandler(service, cq, context,
                    &XzxzServiceTest::AsyncService::RequestPut, true),
        state_(SharedDeferredState()) {}

  ~DeferredPut() override {
    std::lock_guard<std::mutex> lock(state_->mutex);
    ++state_->put_destructions;
    state_->cv.notify_all();
  }

  void DoRpc_() {}

  void DoRpcDeferred(XzGrpcDeferredCompletion completion) {
    std::shared_ptr<XzGrpcDeferredCompletion> owned_completion =
        std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
    bool complete_immediately;
    {
      std::lock_guard<std::mutex> lock(state_->mutex);
      ++state_->put_calls;
      complete_immediately = state_->complete_immediately;
      if (!complete_immediately) {
        state_->completion = [this, owned_completion] {
          response_.set_code(RPC_ABORTED);
          response_.set_message("deferred write");
          (*owned_completion)();
        };
      }
      state_->cv.notify_all();
    }
    if (complete_immediately) {
      response_.set_code(RPC_IO_ERROR);
      response_.set_message("immediate write");
      (*owned_completion)();
    }
  }

 private:
  std::shared_ptr<DeferredRpcState> state_;
};

class ControlGetSnapshot
    : public CallHandler<ControlGetSnapshot, GetSnapshotArg, GetSnapshotReply,
                         XzxzServiceTest, XzxzServiceTest::AsyncService> {
 public:
  ControlGetSnapshot(XzxzServiceTest::AsyncService* service,
                     grpc::ServerCompletionQueue* cq, void* context)
      : CallHandler(service, cq, context,
                    &XzxzServiceTest::AsyncService::RequestGetSnapshot) {}

  void DoRpc_() {
    response_.set_sequence_number(*static_cast<const uint64_t*>(context_));
  }
};

class DeferredDelete
    : public CallHandler<DeferredDelete, DeleteArg, DeleteReply,
                         XzxzServiceTest, XzxzServiceTest::AsyncService> {
 public:
  DeferredDelete(XzxzServiceTest::AsyncService* service,
                 grpc::ServerCompletionQueue* cq, void* context)
      : CallHandler(service, cq, context,
                    &XzxzServiceTest::AsyncService::RequestDelete, true),
        state_(SharedDeferredState()) {}

  void DoRpc_() {}

  void DoRpcDeferred(XzGrpcDeferredCompletion completion) {
    auto owned_completion =
        std::make_shared<XzGrpcDeferredCompletion>(std::move(completion));
    bool complete_immediately;
    {
      std::lock_guard<std::mutex> lock(state_->mutex);
      ++state_->delete_calls;
      complete_immediately = state_->complete_immediately;
      if (!complete_immediately) {
        state_->completion = [this, owned_completion] {
          response_.set_code(RPC_ABORTED);
          response_.set_message("deferred write");
          (*owned_completion)();
        };
      }
      state_->cv.notify_all();
    }
    if (complete_immediately) {
      response_.set_code(RPC_IO_ERROR);
      response_.set_message("immediate write");
      (*owned_completion)();
    }
  }

 private:
  std::shared_ptr<DeferredRpcState> state_;
};

class DeferredGrpcServer final {
 public:
  explicit DeferredGrpcServer(uint64_t sequence = 44)
      : sequence_(sequence), server_(&sequence_) {}

  void Run(const std::string& address) {
    server_.Run(address, 1, {}, "deferred_test", true);
  }

 private:
  uint64_t sequence_;
  XzxzServer<XzxzServiceTest::AsyncService, DeferredPut, DeferredDelete,
             ControlGetSnapshot>
      server_;
};

uint16_t ReserveLocalhostPort() {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return 0;
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  address.sin_port = 0;
  socklen_t length = sizeof(address);
  const int bound = bind(fd, reinterpret_cast<sockaddr*>(&address), length);
  const int named =
      bound == 0
          ? getsockname(fd, reinterpret_cast<sockaddr*>(&address), &length)
          : -1;
  const uint16_t port = named == 0 ? ntohs(address.sin_port) : 0;
  close(fd);
  return port;
}

bool WaitFor(std::condition_variable& cv, std::unique_lock<std::mutex>& lock,
             const std::function<bool()>& predicate) {
  return cv.wait_for(lock, std::chrono::seconds(5), predicate);
}

}  // namespace

TEST(XzGrpcReadCqTest, GetBypassesBlockedWorkerAndUsesFourConnections) {
  const uint16_t port = ReserveLocalhostPort();
  ASSERT_NE(0, port);
  const std::string address = "127.0.0.1:" + std::to_string(port);
  std::promise<void> release;
  ReadCqTestState state;
  state.release_shared_worker = release.get_future().share();
  auto shared_worker = state.shared_worker.get_future();
  XzxzServer<XzxzServiceTest::AsyncService, CallEmptyTest, CallGet> server(
      &state);
  server.Run(address, 1, {}, "grpc_drs", true);
  XzxzClient<XzxzServiceTest, 4> client(address);
  std::future<grpc::Status> slow_call;
  auto unblock = std::move(release);
  slow_call = std::async(std::launch::async, [&] {
    const auto result = client.CallSync<EmptyTestArg, EmptyTestReply>(
        &XzxzServiceTest::Stub::EmptyTest, EmptyTestArg(),
        {std::chrono::system_clock::now() + 10s});
    return *result->GetStatus();
  });
  ASSERT_EQ(std::future_status::ready, shared_worker.wait_for(3s));
  const int initially_ready =
      XzxzClientChannelTestPeer::CountInState(client, GRPC_CHANNEL_READY);
  EXPECT_EQ(1, initially_ready);
  EXPECT_EQ(3,
            XzxzClientChannelTestPeer::CountInState(client, GRPC_CHANNEL_IDLE));

  std::set<std::string> peers;
  const auto read_deadline = std::chrono::system_clock::now() + 2s;
  for (int i = 0; i < 8; ++i) {
    const auto result = client.CallSync<GetArg, GetReply>(
        &XzxzServiceTest::Stub::Get, GetArg(), {read_deadline});
    ASSERT_TRUE(result->GetStatus()->ok())
        << result->GetStatus()->error_message();
    peers.insert(result->GetReplyConstRef().value());
  }
  EXPECT_EQ(std::future_status::timeout, slow_call.wait_for(0s));
  {
    std::lock_guard<std::mutex> lock(state.mutex);
    EXPECT_NE(shared_worker.get(), state.read_worker);
    EXPECT_EQ("grpc_get", state.read_worker_name);
  }
  const int ready =
      XzxzClientChannelTestPeer::CountInState(client, GRPC_CHANNEL_READY);
  EXPECT_EQ(4, ready);
  EXPECT_EQ(4, peers.size());

  unblock.set_value();
  EXPECT_TRUE(slow_call.get().ok());
  const auto ready_deadline = std::chrono::system_clock::now() + 2s;
  EXPECT_TRUE(client.WaitUntilAnyReady(ready_deadline));
  EXPECT_TRUE(client.WaitUntilReady(ready_deadline));
}

TEST(XzGrpcDeferredTest, ReleasesWorkerUntilCompletion) {
  auto state = SharedDeferredState();
  ResetDeferredState(state);
  const uint16_t port = ReserveLocalhostPort();
  ASSERT_NE(0, port);
  const std::string address = "127.0.0.1:" + std::to_string(port);
  DeferredGrpcServer server;
  server.Run(address);
  auto channel =
      grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
  auto stub = XzxzServiceTest::NewStub(channel);
  ASSERT_TRUE(channel->WaitForConnected(std::chrono::system_clock::now() +
                                        std::chrono::seconds(5)));

  PutReply held_reply;
  grpc::Status held_status;
  grpc::ClientContext held_context;
  std::thread held_call([&] {
    PutArg request;
    request.set_key("key");
    request.set_value("value");
    held_status = stub->Put(&held_context, request, &held_reply);
  });

  bool write_admitted;
  {
    std::unique_lock<std::mutex> lock(state->mutex);
    write_admitted =
        WaitFor(state->cv, lock, [&] { return state->completion != nullptr; });
  }
  if (!write_admitted) {
    held_context.TryCancel();
    held_call.join();
    FAIL() << "deferred Put did not reach its completion latch";
    return;
  }

  GetSnapshotReply control_reply;
  grpc::ClientContext control_context;
  ASSERT_TRUE(
      stub->GetSnapshot(&control_context, GetSnapshotArg(), &control_reply)
          .ok());
  EXPECT_EQ(44, control_reply.sequence_number());

  std::function<void()> complete;
  {
    std::lock_guard<std::mutex> lock(state->mutex);
    complete = std::move(state->completion);
  }
  ASSERT_TRUE(static_cast<bool>(complete));
  complete();

  held_call.join();
  ASSERT_TRUE(held_status.ok());
  EXPECT_EQ(RPC_ABORTED, held_reply.code());
  EXPECT_EQ("deferred write", held_reply.message());

  std::unique_lock<std::mutex> lock(state->mutex);
  ASSERT_TRUE(
      WaitFor(state->cv, lock, [&] { return state->put_destructions == 1; }));
  EXPECT_EQ(1, state->put_calls);
}

TEST(XzGrpcDeferredTest, ImmediateCompletionWaitsForHandlerReturn) {
  auto state = SharedDeferredState();
  ResetDeferredState(state);
  state->complete_immediately = true;
  const uint16_t port = ReserveLocalhostPort();
  ASSERT_NE(0, port);
  const std::string address = "127.0.0.1:" + std::to_string(port);
  DeferredGrpcServer server;
  server.Run(address);
  auto channel =
      grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
  auto stub = XzxzServiceTest::NewStub(channel);
  ASSERT_TRUE(channel->WaitForConnected(std::chrono::system_clock::now() +
                                        std::chrono::seconds(5)));

  DeleteReply reply;
  grpc::ClientContext context;
  DeleteArg request;
  request.set_key("key");
  ASSERT_TRUE(stub->Delete(&context, request, &reply).ok());
  EXPECT_EQ(RPC_IO_ERROR, reply.code());
  EXPECT_EQ("immediate write", reply.message());
  std::lock_guard<std::mutex> lock(state->mutex);
  EXPECT_EQ(1, state->delete_calls);
}

TEST(XzGrpcDeferredTest, ServerContextIsIsolatedAcrossSameHandlerType) {
  const uint16_t port_a = ReserveLocalhostPort();
  const uint16_t port_b = ReserveLocalhostPort();
  ASSERT_NE(0, port_a);
  ASSERT_NE(0, port_b);
  ASSERT_NE(port_a, port_b);
  const std::string address_a = "127.0.0.1:" + std::to_string(port_a);
  const std::string address_b = "127.0.0.1:" + std::to_string(port_b);
  constexpr uint64_t sequence_a = 101;
  constexpr uint64_t sequence_b = 202;
  DeferredGrpcServer server_a(sequence_a);
  DeferredGrpcServer server_b(sequence_b);
  server_a.Run(address_a);
  server_b.Run(address_b);
  auto channel_a =
      grpc::CreateChannel(address_a, grpc::InsecureChannelCredentials());
  auto channel_b =
      grpc::CreateChannel(address_b, grpc::InsecureChannelCredentials());
  auto stub_a = XzxzServiceTest::NewStub(channel_a);
  auto stub_b = XzxzServiceTest::NewStub(channel_b);
  ASSERT_TRUE(channel_a->WaitForConnected(std::chrono::system_clock::now() +
                                          std::chrono::seconds(5)));
  ASSERT_TRUE(channel_b->WaitForConnected(std::chrono::system_clock::now() +
                                          std::chrono::seconds(5)));

  const auto check_sequence = [](auto* stub, uint64_t expected) {
    GetSnapshotReply reply;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() +
                         std::chrono::seconds(5));
    const grpc::Status status =
        stub->GetSnapshot(&context, GetSnapshotArg(), &reply);
    ASSERT_TRUE(status.ok()) << status.error_message();
    EXPECT_EQ(expected, reply.sequence_number());
  };
  check_sequence(stub_a.get(), sequence_a);
  check_sequence(stub_b.get(), sequence_b);
  check_sequence(stub_a.get(), sequence_a);
  check_sequence(stub_b.get(), sequence_b);
}

TEST(XzGrpcDeferredTest, CanceledClientCanDrainDeferredCall) {
  auto state = SharedDeferredState();
  ResetDeferredState(state);
  const uint16_t port = ReserveLocalhostPort();
  ASSERT_NE(0, port);
  const std::string address = "127.0.0.1:" + std::to_string(port);
  DeferredGrpcServer server;
  server.Run(address);
  auto channel =
      grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
  auto stub = XzxzServiceTest::NewStub(channel);
  ASSERT_TRUE(channel->WaitForConnected(std::chrono::system_clock::now() +
                                        std::chrono::seconds(5)));

  grpc::ClientContext context;
  PutReply reply;
  grpc::Status status;
  std::thread client([&] {
    PutArg request;
    request.set_key("key");
    request.set_value("value");
    status = stub->Put(&context, request, &reply);
  });
  bool write_admitted;
  {
    std::unique_lock<std::mutex> lock(state->mutex);
    write_admitted =
        WaitFor(state->cv, lock, [&] { return state->completion != nullptr; });
  }
  if (!write_admitted) {
    context.TryCancel();
    client.join();
    FAIL() << "deferred Put did not reach its completion latch";
    return;
  }

  context.TryCancel();
  client.join();
  EXPECT_EQ(grpc::StatusCode::CANCELLED, status.error_code());

  std::function<void()> complete;
  {
    std::lock_guard<std::mutex> lock(state->mutex);
    complete = std::move(state->completion);
  }
  ASSERT_TRUE(static_cast<bool>(complete));
  complete();
  {
    std::unique_lock<std::mutex> lock(state->mutex);
    ASSERT_TRUE(
        WaitFor(state->cv, lock, [&] { return state->put_destructions >= 1; }));
  }
}

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
