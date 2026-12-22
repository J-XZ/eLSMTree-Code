#include "xz_grpc_retry.h"

#include <atomic>
#include <chrono>
#include <future>
#include <string>

#include <grpc/impl/channel_arg_names.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include "db/db_impl.h"
#include "gtest/gtest.h"

struct XzxzClientChannelTestPeer {
  static void ConnectInProcess(leveldb::high_parallel_client_type& client,
                               grpc::Server& server) {
    grpc::ChannelArguments args;
    args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
    const auto channel = server.InProcessChannel(args);
    for (auto& stub : client.stub_list_) {
      stub = XzxzServiceTest::NewStub(channel);
    }
  }
};

namespace {

struct LateReply {
  std::promise<void> entered;
  std::promise<void> release;
};

AUTO_DEFINE_CALL_HANDLER(EmptyTest, {
  auto* reply = static_cast<LateReply*>(context_);
  reply->entered.set_value();
  reply->release.get_future().wait_for(std::chrono::seconds(5));
});

TEST(XzGrpcCallTest, ShutdownDrainsCanceledHandlerBeforeClosingQueue) {
  using namespace std::chrono_literals;
  using Server = XzxzServer<XzxzServiceTest::AsyncService, CallEmptyTest>;
  LateReply reply;
  auto server = std::make_unique<Server>(&reply);
  auto* transport = server->Run("", 2, {}, "late_reply", true);
  auto stub = XzxzServiceTest::NewStub(transport->InProcessChannel({}));
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + 5s);
  auto client = std::async(std::launch::async, [&] {
    EmptyTestReply response;
    return stub->EmptyTest(&context, EmptyTestArg{}, &response);
  });
  ASSERT_EQ(reply.entered.get_future().wait_for(5s), std::future_status::ready);
  context.TryCancel();
  EXPECT_EQ(client.get().error_code(), grpc::StatusCode::CANCELLED);
  // Transport shutdown can finish while the application still owes Finish().
  transport->Shutdown();
  auto close = std::async(std::launch::async, [&] { server.reset(); });
  EXPECT_EQ(close.wait_for(100ms), std::future_status::timeout);
  reply.release.set_value();
  EXPECT_EQ(close.wait_for(5s), std::future_status::ready);
}

TEST(XzGrpcCallTest, ShutdownCancelFlag) {
  XzGrpcClearCancel();
  EXPECT_FALSE(XzGrpcShutdownRequested());
  XzGrpcRequestCancel();
  EXPECT_TRUE(XzGrpcShutdownRequested());
  XzGrpcClearCancel();
  EXPECT_FALSE(XzGrpcShutdownRequested());
}

TEST(XzGrpcCallTest, AppliesDeadline) {
  grpc::ClientContext context;
  const auto deadline = std::chrono::time_point_cast<std::chrono::seconds>(
      std::chrono::system_clock::now() + std::chrono::seconds(10));
  XzGrpcApplyAttempt(&context, {deadline});
  EXPECT_EQ(deadline, context.deadline());
}

class InterruptedMain final : public XzxzServiceTest::Service {
 public:
  grpc::Status ReportFlush(grpc::ServerContext*, const ReportFlushArg* arg,
                           ReportFlushReply*) override {
    if (arg->which_mem_seq() == 2) installed_flush.store(arg->which_mem_seq());
    return {grpc::StatusCode::UNAVAILABLE, "lost flush reply"};
  }

  grpc::Status CommitCompaction(grpc::ServerContext*,
                                const CommitCompactionArg* arg,
                                CommitCompactionReply*) override {
    committed_job.store(arg->job_id());
    return {grpc::StatusCode::DEADLINE_EXCEEDED, "lost commit reply"};
  }

  grpc::Status LeaseFileNumbers(grpc::ServerContext*,
                                const LeaseFileNumbersArg*,
                                LeaseFileNumbersReply*) override {
    leasing.set_value();
    if (release.get_future().wait_for(std::chrono::seconds(5)) !=
        std::future_status::ready) {
      return {grpc::StatusCode::DEADLINE_EXCEEDED, "lease test timeout"};
    }
    return grpc::Status::OK;
  }

  std::atomic<uint64_t> installed_flush{0};
  std::atomic<uint64_t> committed_job{0};
  std::promise<void> leasing;
  std::promise<void> release;
};

TEST(XzGrpcCallTest, WaitMainOnLostFlushCommitAndInflightLease) {
  using namespace std::chrono_literals;
  using leveldb::ClassifyMainReply;
  using leveldb::MainReply;
  InterruptedMain service;
  grpc::ServerBuilder builder;
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  ASSERT_NE(server, nullptr);
  leveldb::high_parallel_client_type client("10.10.1.8:5000");
  XzxzClientChannelTestPeer::ConnectInProcess(client, *server);
  const XzGrpcAttemptOptions options{std::chrono::system_clock::now() + 5s};
  for (int seq : {1, 2}) {
    ReportFlushArg arg;
    arg.set_which_mem_seq(seq);
    auto call = client.CallSync<ReportFlushArg, ReportFlushReply>(
        &XzxzServiceTest::Stub::ReportFlush, arg, options);
    EXPECT_EQ(service.installed_flush.load(), seq == 2 ? 2u : 0u);
    EXPECT_EQ(call->GetStatus()->error_code(), grpc::StatusCode::UNAVAILABLE);
    EXPECT_EQ(ClassifyMainReply(call->GetStatus()->ok(),
                                call->GetReplyConstRef().status()),
              MainReply::kWaitMain);
  }
  CommitCompactionArg commit;
  commit.set_job_id(9);
  auto call = client.CallSync<CommitCompactionArg, CommitCompactionReply>(
      &XzxzServiceTest::Stub::CommitCompaction, commit, options);
  EXPECT_EQ(service.committed_job.load(), 9u);
  EXPECT_EQ(call->GetStatus()->error_code(),
            grpc::StatusCode::DEADLINE_EXCEEDED);
  EXPECT_EQ(ClassifyMainReply(call->GetStatus()->ok(),
                              call->GetReplyConstRef().status()),
            MainReply::kWaitMain);

  auto lease = std::async(std::launch::async, [&] {
    return client.CallSync<LeaseFileNumbersArg, LeaseFileNumbersReply>(
        &XzxzServiceTest::Stub::LeaseFileNumbers, LeaseFileNumbersArg{},
        options);
  });
  EXPECT_EQ(service.leasing.get_future().wait_for(1s),
            std::future_status::ready);
  XzGrpcCancelPeer("10.10.1.8:5000");
  EXPECT_EQ(lease.wait_for(1s), std::future_status::ready);
  service.release.set_value();
  auto result = lease.get();
  EXPECT_EQ(result->GetStatus()->error_code(), grpc::StatusCode::CANCELLED);
  EXPECT_EQ(ClassifyMainReply(result->GetStatus()->ok(),
                              result->GetReplyConstRef().status()),
            MainReply::kWaitMain);
  EXPECT_EQ(ClassifyMainReply(true, "IO error: outcome-unknown: sync"),
            MainReply::kWaitMain);
  EXPECT_EQ(ClassifyMainReply(true, "stale epoch"), MainReply::kRejected);
  EXPECT_EQ(ClassifyMainReply(true, ""), MainReply::kAccepted);
}

class WaitingService final : public XzxzServiceTest::Service {
 public:
  grpc::Status Get(grpc::ServerContext*, const GetArg*, GetReply*) override {
    if (started.exchange(true)) return grpc::Status::OK;
    entered.set_value();
    return release.get_future().wait_for(std::chrono::seconds(5)) ==
                   std::future_status::ready
               ? grpc::Status::OK
               : grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED,
                              "test server wait");
  }

  std::atomic<bool> started{false};
  std::promise<void> entered;
  std::promise<void> release;
};

TEST(XzGrpcCallTest, CancelsOnlyTheSelectedPeer) {
  using namespace std::chrono_literals;
  WaitingService dead_service;
  WaitingService healthy_service;
  WaitingService allocator_service;
  grpc::ServerBuilder dead_builder;
  grpc::ServerBuilder healthy_builder;
  grpc::ServerBuilder allocator_builder;
  dead_builder.RegisterService(&dead_service);
  healthy_builder.RegisterService(&healthy_service);
  allocator_builder.RegisterService(&allocator_service);
  auto dead_server = dead_builder.BuildAndStart();
  auto healthy_server = healthy_builder.BuildAndStart();
  auto allocator_server = allocator_builder.BuildAndStart();
  ASSERT_NE(dead_server.get(), nullptr);
  ASSERT_NE(healthy_server.get(), nullptr);
  ASSERT_NE(allocator_server.get(), nullptr);

  leveldb::high_parallel_client_type dead("10.10.1.5:5000");
  leveldb::high_parallel_client_type healthy("10.10.1.5:6000");
  leveldb::high_parallel_client_type allocator("10.10.1.5:7000");
  XzxzClientChannelTestPeer::ConnectInProcess(dead, *dead_server);
  XzxzClientChannelTestPeer::ConnectInProcess(healthy, *healthy_server);
  XzxzClientChannelTestPeer::ConnectInProcess(allocator, *allocator_server);
  const XzGrpcAttemptOptions options{std::chrono::system_clock::now() + 5s};
  const auto dead_started = dead_service.entered.get_future();
  const auto healthy_started = healthy_service.entered.get_future();
  auto dead_call = std::async(std::launch::async, [&] {
    return dead.CallSync<GetArg, GetReply>(&XzxzServiceTest::Stub::Get,
                                           GetArg{}, options);
  });
  auto healthy_call = healthy.CallAsync<GetArg, GetReply>(
      &XzxzServiceTest::Stub::PrepareAsyncGet, GetArg{}, nullptr, nullptr,
      options);
  EXPECT_EQ(dead_started.wait_for(1s), std::future_status::ready);
  EXPECT_EQ(healthy_started.wait_for(1s), std::future_status::ready);
  auto allocation = allocator.CallAsync<GetArg, GetReply>(
      &XzxzServiceTest::Stub::PrepareAsyncGet, GetArg{}, nullptr, nullptr,
      options);
  EXPECT_EQ(allocator_service.entered.get_future().wait_for(1s),
            std::future_status::ready);

  XzGrpcCancelPeer("10.10.1.5:5000");
  EXPECT_EQ(dead_call.wait_for(1s), std::future_status::ready);
  EXPECT_FALSE(healthy_call->IsDone());
  dead_service.release.set_value();
  healthy_service.release.set_value();
  allocator_service.release.set_value();
  EXPECT_EQ(dead_call.get()->GetStatus()->error_code(),
            grpc::StatusCode::CANCELLED);
  healthy_call->Wait();
  EXPECT_TRUE(healthy_call->GetStatus()->ok());
  allocation->Wait();
  EXPECT_TRUE(allocation->GetStatus()->ok());
  for (auto* client : {&healthy, &allocator}) {
    auto call = client->CallSync<GetArg, GetReply>(&XzxzServiceTest::Stub::Get,
                                                   GetArg{}, options);
    EXPECT_TRUE(call->GetStatus()->ok());
  }

  auto late_call =
      dead.CallAsync<GetArg, GetReply>(&XzxzServiceTest::Stub::PrepareAsyncGet,
                                       GetArg{}, nullptr, nullptr, options);
  late_call->Wait();
  EXPECT_TRUE(late_call->GetStatus()->ok());
}

}  // namespace

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
