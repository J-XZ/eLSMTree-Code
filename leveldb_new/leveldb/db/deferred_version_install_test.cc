#include "db/db_impl.h"
#include "db/write_rpc_status.h"

#include <functional>
#include <semaphore>

#include "gtest/gtest.h"

namespace leveldb {
namespace {

using namespace std::chrono_literals;

struct InstallTestState {
  std::mutex mutex;
  std::condition_variable cv;
  DeferredDbWaiters waiters;
  RoutingCache routing;
  MainAuthorityRecord authority{8, MainAuthorityState::kReady, 0, 4};
  std::atomic<bool> waiting{false}, frozen{false};
  std::shared_ptr<const RoutingCheckpointTracker> checkpoint;
  std::optional<uint32_t> dead;

  RoutingCache::WaitState RouteState() {
    return {authority, waiting, frozen, checkpoint,
            [this](uint32_t node, uint64_t) { return node != dead; }};
  }

  FailComputeWorker control;
  std::function<void()> fail_peer;
  std::function<void(const Status&)> slow_report;
  std::function<void()> ordinary_work;
  size_t parked = 0;
  size_t settled = 0;

  void Park(XzGrpcDeferredCompletion completion,
            std::function<void(const Status&)> reply) {
    auto done = std::make_shared<DeferredDbRpc>(std::move(completion),
                                                std::move(reply));
    std::lock_guard lock(mutex);
    waiters.Park({.poll_locked = [] { return std::optional<Status>{}; },
                  .complete =
                      [this, done](const Status& status) {
                        {
                          std::lock_guard lock(mutex);
                          ++settled;
                        }
                        done->Complete(status);
                        done->Complete(Status::OK());
                      }});
    ++parked;
    cv.notify_all();
  }

  void Close() {
    DeferredDbWaiters::Ready ready;
    {
      std::lock_guard lock(mutex);
      waiters.TakeReady(Status::Aborted("DB is shutting down"), &ready);
    }
    for (auto& [complete, status] : ready) complete(status);
    control.Close();
  }
};

AUTO_DEFINE_CALL_HANDLER(EmptyTest, {
  auto& state = *static_cast<InstallTestState*>(context_);
  if (state.ordinary_work) state.ordinary_work();
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(ReportVersionEditPb, {
  const auto& edit = request_.ordered_edit();
  if (edit.epoch() == 1) {
    response_.set_applied_watermark(edit.edit_id());
    response_.set_accepted_edit_id(edit.edit_id());
    completion();
    return;
  }
  auto& state = *static_cast<InstallTestState*>(context_);
  auto done = std::make_shared<DeferredDbRpc>(
      std::move(completion),
      [this](const Status&) { response_.set_accepted_edit_id(1); });
  std::lock_guard lock(state.mutex);
  state.slow_report = [done](const Status& status) { done->Complete(status); };
  state.cv.notify_all();
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(FailComputeNode, {
  auto& state = *static_cast<InstallTestState*>(context_);
  auto done = std::make_shared<DeferredDbRpc>(
      std::move(completion),
      [this](const Status& status) { response_.set_ok(status.ok()); });
  if (!state.control.Submit([&state, done](bool closing) {
        if (!closing) state.fail_peer();
        done->Complete(closing ? Status::Aborted("closed") : Status::OK());
      })) {
    done->Complete(Status::Aborted("closed"));
  }
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(GetRoutingTable, {
  auto& state = *static_cast<InstallTestState*>(context_);
  auto waiter = state.routing.RoutingTableWaiter(
      request_, &response_, std::move(completion),
      DeferredDbWaiters::Deadline::max(), state.RouteState());
  std::unique_lock lock(state.mutex);
  const auto status =
      waiter.PollLocked(Status::OK(), false, std::chrono::steady_clock::now());
  if (!status) {
    state.waiters.Park(std::move(waiter));
    ++state.parked;
    state.cv.notify_all();
    return;
  }
  lock.unlock();
  waiter.complete(*status);
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(ReportFlush, {
  static_cast<InstallTestState*>(context_)->Park(
      std::move(completion), [this](const Status& status) {
        response_.set_status(status.ToString());
      });
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(CommitCompaction, {
  static_cast<InstallTestState*>(context_)->Park(
      std::move(completion), [this](const Status& status) {
        response_.set_status(status.ToString());
      });
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(GetSnapshot, {
  static_cast<InstallTestState*>(context_)->Park(
      std::move(completion), [this](const Status& status) {
        SetWriteRpcDbStatus(&response_, status);
      });
});

AUTO_DEFINE_DEFERRED_CALL_HANDLER(WaitReArrangeSync, {
  static_cast<InstallTestState*>(context_)->Park(
      std::move(completion),
      [this](const Status& status) { response_.set_status(status.Encode()); });
});

class InstallTestServer {
 public:
  explicit InstallTestServer(InstallTestState* state,
                             size_t ordinary_workers = 1)
      : state_(state) {
    grpc::ServerBuilder builder;
    builder.RegisterService(&service_);
    ordinary_ = builder.AddCompletionQueue();
    control_ = builder.AddCompletionQueue();
    server_ = builder.BuildAndStart();
    stub = XzxzServiceTest::NewStub(server_->InProcessChannel({}));

    Register<CallEmptyTest>(ordinary_.get());
    Register<CallReportVersionEditPb>(ordinary_.get());
    Register<CallGetRoutingTable>(ordinary_.get());
    Register<CallReportFlush>(ordinary_.get());
    Register<CallCommitCompaction>(ordinary_.get());
    Register<CallGetSnapshot>(ordinary_.get());
    Register<CallWaitReArrangeSync>(ordinary_.get());
    using Control = FailComputeControlHandler<CallFailComputeNode>;
    static_assert(Control::UsesDedicatedReadCq());
    Register<Control>(control_.get());

    for (size_t i = 0; i < ordinary_workers; ++i) {
      workers_.emplace_back(Poll, ordinary_.get());
    }
    workers_.emplace_back(Poll, control_.get());
  }

  ~InstallTestServer() {
    state_->Close();
    std::function<void(const Status&)> slow;
    {
      std::lock_guard lock(state_->mutex);
      slow = std::move(state_->slow_report);
    }
    if (slow) slow(Status::Aborted("closed"));
    server_->Shutdown(std::chrono::system_clock::now() + 2s);
    ordinary_->Shutdown();
    control_->Shutdown();
    for (auto& worker : workers_) worker.join();
  }

  GetRoutingTableReply Lookup(const GetRoutingTableArg& request) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + 2s);
    GetRoutingTableReply reply;
    EXPECT_TRUE(stub->GetRoutingTable(&ctx, request, &reply).ok());
    return reply;
  }

  std::unique_ptr<XzxzServiceTest::Stub> stub;

 private:
  template <typename Handler>
  void Register(grpc::ServerCompletionQueue* cq) {
    (new Handler(&service_, cq, state_))->Proceed();
  }

  static void Poll(grpc::ServerCompletionQueue* cq) {
    void* tag;
    bool ok;
    while (cq->Next(&tag, &ok)) {
      auto* call = static_cast<CallData*>(tag);
      if (!ok) call->SetFinish();
      call->Proceed();
    }
  }

  InstallTestState* state_;
  XzxzServiceTest::AsyncService service_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<grpc::ServerCompletionQueue> ordinary_, control_;
  std::vector<std::thread> workers_;
};

void* NextTag(grpc::CompletionQueue& cq) {
  void* tag = nullptr;
  bool ok = false;
  const auto event =
      cq.AsyncNext(&tag, &ok, std::chrono::system_clock::now() + 4s);
  EXPECT_EQ(event, grpc::CompletionQueue::GOT_EVENT);
  EXPECT_TRUE(ok);
  return tag;
}

struct ClientCompletionQueue : grpc::CompletionQueue {
  ~ClientCompletionQueue() {
    Shutdown();
    void* tag;
    bool ok;
    while (Next(&tag, &ok)) {
    }
  }
};

TEST(DeferredVersionInstallTest, ReadyRoutingNeverParks) {
  InstallTestState state;
  InstallTestServer server(&state);
  GetRoutingTableArg request;
  EXPECT_TRUE(
      Status::Decode(server.Lookup(request).status()).IsUnavailableView());
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{3, 0, "", "", 1, 4}};
  state.routing.Store(map);
  EXPECT_EQ(server.Lookup(request).table().entries_size(), 1);
  request.set_wait_dead_boot_inc(3);
  EXPECT_TRUE(
      Status::Decode(server.Lookup(request).status()).IsInvalidArgument());
  request.set_wait_dead_node_id(0);
  auto reply = server.Lookup(request);
  ASSERT_EQ(reply.table().entries_size(), 1);
  EXPECT_EQ(reply.table().entries(0).boot_inc(), 4u);
  request.clear_wait_dead_boot_inc();
  EXPECT_TRUE(
      Status::Decode(server.Lookup(request).status()).IsInvalidArgument());
  std::lock_guard lock(state.mutex);
  EXPECT_EQ(state.parked, 0u);
  EXPECT_TRUE(state.waiters.empty());
}

GetRoutingTableArg PointWait() {
  GetRoutingTableArg request;
  auto* wait = request.mutable_wait_route();
  wait->set_authority_epoch(8);
  wait->set_membership_epoch(0);
  wait->set_observed_routing_version(0);
  wait->set_owner_node_id(0);
  wait->set_owner_boot_inc(4);
  wait->set_observed_shard_epoch(0);
  wait->set_min_shard_epoch(1);
  return request;
}

TEST(DeferredVersionInstallTest,
     RouteWaitChecksPresenceAndReadyAuthorityInHandler) {
  InstallTestState state;
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{0, 0, "", "", 1, 4}};
  state.routing.Store(map);
  InstallTestServer server(&state);
  auto reply = server.Lookup(PointWait());
  EXPECT_TRUE(Status::Decode(reply.status()).ok());
  EXPECT_EQ(reply.authority_epoch(), 8u);
  EXPECT_FALSE(reply.has_cancelled_generation());
  ASSERT_EQ(reply.table().entries_size(), 1);
  auto request = PointWait();
  request.mutable_wait_route()->set_authority_epoch(7);
  reply = server.Lookup(request);
  EXPECT_TRUE(Status::Decode(reply.status()).IsUnavailableView());
  EXPECT_EQ(reply.authority_epoch(), 8u);
  EXPECT_FALSE(reply.has_table());
  auto invalid = [&] {
    return Status::Decode(server.Lookup(request).status()).IsInvalidArgument();
  };
  for (auto clear :
       {&RouteWait::clear_authority_epoch, &RouteWait::clear_membership_epoch,
        &RouteWait::clear_observed_routing_version,
        &RouteWait::clear_owner_node_id, &RouteWait::clear_owner_boot_inc,
        &RouteWait::clear_observed_shard_epoch,
        &RouteWait::clear_min_shard_epoch}) {
    request = PointWait();
    std::invoke(clear, request.mutable_wait_route());
    EXPECT_TRUE(invalid());
  }
  request = PointWait();
  request.set_wait_dead_boot_inc(4);
  request.set_wait_dead_node_id(0);
  EXPECT_TRUE(invalid());
  request = PointWait();
  auto* wait = request.mutable_wait_route();
  wait->set_owner_boot_inc(0);
  EXPECT_TRUE(invalid());
  wait->set_owner_boot_inc(4);
  wait->set_target_generation(0);
  EXPECT_TRUE(invalid());
  wait->set_target_generation(2);
  wait->set_min_shard_epoch(0);
  EXPECT_TRUE(invalid());
  auto* source = wait->mutable_retired_source();
  source->set_source_node_id(3);
  source->set_source_boot_inc(5);
  EXPECT_TRUE(invalid());
  wait->clear_target_generation();
  source->set_source_node_id(0);
  EXPECT_TRUE(invalid());
  source->set_source_node_id(3);
  source->set_source_boot_inc(0);
  EXPECT_TRUE(invalid());
  source->set_source_boot_inc(5);
  source->set_min_key_include("z");
  source->set_max_key_not_include("a");
  EXPECT_TRUE(invalid());
  std::lock_guard lock(state.mutex);
  EXPECT_EQ(state.parked, 0u);
}

TEST(DeferredVersionInstallTest,
     RouteWaitRequiresReadyLiveMappingThenPinsPublishedTable) {
  using Clock = std::chrono::steady_clock;
  InstallTestState state;
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{0, 0, "", "m", 0, 4}, {1, 3, "m", "", 2, 5}};
  state.routing.Store(map);
  auto request = PointWait();
  auto* wait = request.mutable_wait_route();
  wait->set_membership_epoch(1);
  wait->set_observed_routing_version(4);
  wait->set_owner_node_id(3);
  wait->set_owner_boot_inc(5);
  wait->set_observed_shard_epoch(1);
  wait->set_min_shard_epoch(2);
  GetRoutingTableReply reply;
  auto rpc = std::make_shared<XzGrpcDeferredCallState>();
  int finishes = 0;
  rpc->finish = [&] {
    std::lock_guard lock(state.mutex);
    ++finishes;
  };
  rpc->MarkProcessReturned();
  auto waiter = state.routing.RoutingTableWaiter(
      request, &reply, XzGrpcDeferredCompletion(rpc), Clock::time_point::max(),
      state.RouteState());
  DeferredDbWaiters::Ready ready;
  {
    std::lock_guard lock(state.mutex);
    ASSERT_FALSE(waiter.PollLocked(Status::OK(), false, Clock::now()));
    state.waiters.Park(std::move(waiter));
    auto poll = [&] {
      state.waiters.TakeReady(Status::OK(), &ready);
      return !ready.empty();
    };
    auto next = *map;
    next.membership_epoch = 1;
    next.routing_commit_version = 3;
    state.routing.Store(std::make_shared<ActiveRangeMap>(next));
    EXPECT_FALSE(poll());
    next.routing_commit_version = 4;
    state.routing.Store(std::make_shared<ActiveRangeMap>(next));
    state.waiting = true;
    EXPECT_FALSE(poll());
    state.waiting = false;
    state.frozen = true;
    EXPECT_FALSE(poll());
    state.frozen = false;
    state.authority.state = MainAuthorityState::kRecovering;
    EXPECT_FALSE(poll());
    state.authority.state = MainAuthorityState::kReady;
    state.dead = 3;
    EXPECT_FALSE(poll());
    auto removed = next.BuildAfterNodeRemoval(3, 3, 50);
    ++removed.membership_epoch;
    state.routing.Store(std::make_shared<ActiveRangeMap>(removed));
    ASSERT_TRUE(poll());
    EXPECT_TRUE(state.waiters.empty());
    EXPECT_FALSE(reply.has_table());
    state.routing.Store(map);
  }
  ASSERT_EQ(ready.size(), 1u);
  ready.front().first(ready.front().second);
  ready.front().first(Status::Aborted("duplicate"));
  EXPECT_EQ(finishes, 1);
  EXPECT_TRUE(Status::Decode(reply.status()).ok());
  EXPECT_EQ(reply.table().membership_epoch(), 2u);
  EXPECT_EQ(reply.table().entries_size(), 1);
  EXPECT_EQ(reply.authority_epoch(), 8u);
}

TEST(DeferredVersionInstallTest,
     StoreBetweenPollAndParkPinsSnapshotUntilUnlockedReply) {
  using Clock = std::chrono::steady_clock;
  InstallTestState state;
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{3, 0, "", "", 1, 4}};
  state.routing.Store(map);
  GetRoutingTableArg request;
  request.set_wait_dead_node_id(0);
  request.set_wait_dead_boot_inc(4);
  GetRoutingTableReply reply;
  auto rpc = std::make_shared<XzGrpcDeferredCallState>();
  int finishes = 0;
  rpc->finish = [&] {
    std::lock_guard lock(state.mutex);
    ++finishes;
  };
  rpc->MarkProcessReturned();
  auto waiter = state.routing.RoutingTableWaiter(
      request, &reply, XzGrpcDeferredCompletion(rpc), Clock::time_point::max(),
      state.RouteState());
  std::promise<void> stored;
  auto store_done = stored.get_future();
  DeferredDbWaiters::Ready ready;
  std::future<void> publisher;
  {
    std::unique_lock lock(state.mutex);
    ASSERT_FALSE(waiter.PollLocked(Status::OK(), false, Clock::now()));
    publisher = std::async(std::launch::async, [&] {
      auto next = std::make_shared<ActiveRangeMap>(*map);
      next->entries[0].boot_inc = 5;
      state.routing.Store(next);
      stored.set_value();
      std::lock_guard notify(state.mutex);
      state.waiters.TakeReady(Status::OK(), &ready);
      state.cv.notify_all();
    });
    ASSERT_EQ(store_done.wait_for(2s), std::future_status::ready);
    state.waiters.Park(std::move(waiter));
    state.frozen = true;
    state.waiters.TakeReady(Status::OK(), &ready);
    EXPECT_TRUE(ready.empty());
    state.frozen = false;
    ASSERT_TRUE(state.cv.wait_for(lock, 2s, [&] { return !ready.empty(); }));
    EXPECT_TRUE(state.waiters.empty());
    EXPECT_FALSE(reply.has_table());
  }
  publisher.get();
  state.routing.Store(map);
  ASSERT_EQ(ready.size(), 1u);
  auto& [complete, status] = ready.front();
  ASSERT_TRUE(status.ok());
  complete(status);
  complete(Status::Aborted("duplicate"));
  ASSERT_EQ(reply.table().entries_size(), 1);
  EXPECT_EQ(reply.table().entries(0).boot_inc(), 5u);
  EXPECT_EQ(reply.authority_epoch(), 8u);
  EXPECT_TRUE(Status::Decode(reply.status()).ok());
  EXPECT_EQ(finishes, 1);
}

TEST(DeferredVersionInstallTest,
     FlushRetryDeadlineNeverOverridesDatabaseFailure) {
  using Clock = std::chrono::steady_clock;
  const auto now = Clock::now();
  DeferredDbWaiters::Waiter waiter{
      .poll_locked = [] { return std::optional<Status>{}; },
      .deadline = now,
      .timeout_locked =
          [] { return Status::UnavailableView("RETRY_FLUSH_BARRIER"); }};
  EXPECT_FALSE(waiter.PollLocked(Status::OK(), false, now - 1ms));
  EXPECT_TRUE(waiter.PollLocked(Status::OK(), false, now)->IsUnavailableView());
  EXPECT_TRUE(waiter.PollLocked(Status::OutcomeUnknown("sync"), false, now)
                  ->IsOutcomeUnknown());
  EXPECT_TRUE(
      waiter.PollLocked(Status::Aborted("shutdown"), false, now)->IsAborted());
}

TEST(DeferredVersionInstallTest, RoutingTerminalAndDeadlinePrecedeReadiness) {
  using Clock = std::chrono::steady_clock;
  InstallTestState state;
  auto& cache = state.routing;
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{0, 0, "", "", 1, 4}};
  cache.Store(map);
  for (bool dead : {false, true}) {
    GetRoutingTableArg request;
    if (dead) {
      request.set_wait_dead_node_id(0);
      request.set_wait_dead_boot_inc(4);
    }
    GetRoutingTableReply reply;
    auto rpc = std::make_shared<XzGrpcDeferredCallState>();
    const auto limit = dead ? 120s : 5s;
    const auto start = Clock::now();
    auto waiter =
        cache.RoutingTableWaiter(request, &reply, XzGrpcDeferredCompletion(rpc),
                                 Clock::time_point::max(), state.RouteState());
    EXPECT_GE(waiter.deadline, start + limit);
    EXPECT_LE(waiter.deadline, Clock::now() + limit);
    EXPECT_TRUE(waiter.PollLocked(Status::IOError("background"), false, start)
                    ->IsIOError());
    EXPECT_TRUE(waiter.PollLocked(Status::OK(), true, start)->IsAborted());
    EXPECT_TRUE(
        waiter.PollLocked(Status::OK(), false, waiter.deadline)->IsAborted());
    DeferredDbWaiters queue;
    DeferredDbWaiters::Ready ready;
    waiter.deadline = start;
    queue.Park(std::move(waiter));
    rpc->Cancel();
    queue.TakeReady(Status::OK(), &ready);
    queue.TakeReady(Status::OK(), &ready);
    EXPECT_TRUE(queue.empty());
    ASSERT_EQ(ready.size(), 1u);
    ready[0].first(ready[0].second);
    EXPECT_TRUE(Status::Decode(reply.status()).IsAborted());
    EXPECT_FALSE(reply.has_table());
  }
}

TEST(DeferredVersionInstallTest, RoutingWaitPrecedesFailureAndWakesAtCutover) {
  InstallTestState state;
  auto map = std::make_shared<ActiveRangeMap>();
  map->entries = {{0, 7, "", "k", 1, 4}, {1, 19, "k", "", 1, 8}};
  state.routing.Store(map);
  state.fail_peer = [&] {
    DeferredDbWaiters::Ready ready;
    auto next = std::make_shared<ActiveRangeMap>(
        map->BuildAfterNodeRemoval(19, 2, 120));
    ++next->routing_commit_version;
    state.routing.Store(next);
    {
      std::lock_guard lock(state.mutex);
      state.waiters.TakeReady(Status::OK(), &ready);
    }
    for (auto& [complete, status] : ready) complete(status);
  };
  InstallTestServer server(&state);
  ClientCompletionQueue cq;
  GetRoutingTableArg request;
  request.set_wait_dead_node_id(19);
  request.set_wait_dead_boot_inc(8);
  GetRoutingTableReply reply;
  grpc::Status status;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 7s);
  auto call = server.stub->PrepareAsyncGetRoutingTable(&ctx, request, &cq);
  call->StartCall();
  call->Finish(&reply, &status, &reply);
  {
    std::unique_lock lock(state.mutex);
    ASSERT_TRUE(state.cv.wait_for(lock, 4s, [&] { return state.parked == 1; }));
    DeferredDbWaiters::Ready ready;
    state.waiters.TakeReady(Status::OK(), &ready);
    EXPECT_TRUE(ready.empty());
  }
  grpc::ClientContext failure;
  failure.set_deadline(std::chrono::system_clock::now() + 2s);
  FailComputeNodeArg arg;
  arg.set_dead_node_id(19);
  FailComputeNodeReply result;
  ASSERT_TRUE(server.stub->FailComputeNode(&failure, arg, &result).ok());
  ASSERT_TRUE(result.ok());
  ASSERT_EQ(NextTag(cq), &reply);
  ASSERT_TRUE(status.ok());
  ASSERT_TRUE(Status::Decode(reply.status()).ok());
  ASSERT_EQ(reply.table().entries_size(), 1);
  EXPECT_EQ(reply.table().entries(0).node_id(), 7u);
  EXPECT_TRUE(reply.table().entries(0).max_key_not_include().empty());
  EXPECT_EQ(reply.table().routing_commit_version(), 1u);
}

TEST(DeferredVersionInstallTest, IndependentAckWindowAndControlCapacity) {
  VersionEditOutbox outbox;
  std::vector<DBImpl::FollowerPropagation> followers(2);
  std::array<bool, 2> live{true, true};
  const auto is_live = [&](size_t i) { return live[i]; };
  InstallTestState state;
  std::mutex window_mutex;
  std::condition_variable window_cv;
  std::counting_semaphore<15> occupied(0);
  std::promise<void> release;
  auto release_workers = release.get_future().share();
  std::atomic<bool> occupy_workers{false};
  state.ordinary_work = [&] {
    if (!occupy_workers.load()) return;
    occupied.release();
    release_workers.wait_for(5s);
  };
  state.fail_peer = [&] {
    std::lock_guard lock(window_mutex);
    live[1] = false;
    followers[1].CancelIfOffline(live[1]);
    const auto min = DBImpl::MinFollowerWatermark(outbox.NextEditId() - 1,
                                                  followers, is_live);
    outbox.TruncateUpTo(min);
    window_cv.notify_all();
  };
  InstallTestServer server(&state, 15);
  ClientCompletionQueue cq;

  const auto send = [&](size_t i, uint64_t published) {
    auto& follower = followers[i];
    ASSERT_TRUE(follower.progress.CanSend(published, live[i]));
    follower.progress.Start();
    follower.call = std::make_unique<
        AsyncClientCallBaseWithType<ReportVersionEditPbReply>>();
    auto& rpc = follower.call->rep_;
    rpc.context.set_deadline(std::chrono::system_clock::now() + 10s);
    ReportVersionEditPbArg request;
    request.mutable_ordered_edit()->set_epoch(i + 1);
    request.mutable_ordered_edit()->set_edit_id(
        follower.progress.next_edit_id_to_send());
    rpc.response_reader = server.stub->PrepareAsyncReportVersionEditPb(
        &rpc.context, request, &cq);
    rpc.response_reader->StartCall();
    rpc.response_reader->Finish(&rpc.reply, &rpc.status, &follower);
  };

  for (uint64_t id = 1; id <= DBImpl::kOrderedSendWindow; ++id) {
    ASSERT_FALSE(DBImpl::FollowerWindowFull(id, followers, is_live));
    OrderedVersionEdit assigned;
    ASSERT_TRUE(outbox.Append({}, &assigned).ok());
    ASSERT_EQ(assigned.edit_id, id);
    if (id == 1) {
      send(1, id);
      std::unique_lock lock(state.mutex);
      ASSERT_TRUE(
          state.cv.wait_for(lock, 4s, [&] { return !!state.slow_report; }));
    }
    send(0, id);
    ASSERT_EQ(NextTag(cq), &followers[0]);
    auto& fast = followers[0];
    ASSERT_TRUE(fast.call->GetStatus()->ok());
    const auto& reply = fast.call->GetReplyConstRef();
    fast.progress.Finish();
    fast.progress.Ack(reply.applied_watermark(), reply.accepted_edit_id());
    fast.call.reset();
    ASSERT_EQ(fast.progress.acked_watermark(), id);
    ASSERT_EQ(followers[1].progress.acked_watermark(), 0u);
    outbox.TruncateUpTo(DBImpl::MinFollowerWatermark(id, followers, is_live));
  }

  const auto next = outbox.NextEditId();
  ASSERT_TRUE(DBImpl::FollowerWindowFull(next, followers, is_live));
  EXPECT_EQ(outbox.PendingCount(), DBImpl::kOrderedSendWindow);
  {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + 2s);
    EmptyTestReply reply;
    EXPECT_TRUE(server.stub->EmptyTest(&ctx, {}, &reply).ok());
  }

  std::promise<void> installer_waiting;
  auto waiting = installer_waiting.get_future();
  auto install_next = std::async(std::launch::async, [&] {
    std::unique_lock lock(window_mutex);
    installer_waiting.set_value();
    if (!window_cv.wait_for(lock, 4s, [&] {
          return !DBImpl::FollowerWindowFull(next, followers, is_live);
        }))
      return Status::IOError("edit window remained full");
    OrderedVersionEdit installed;
    return outbox.Append({}, &installed);
  });
  ASSERT_EQ(waiting.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(install_next.wait_for(0s), std::future_status::timeout);

  occupy_workers.store(true);
  std::vector<std::future<grpc::Status>> ordinary_calls;
  for (size_t i = 0; i < 15; ++i) {
    ordinary_calls.push_back(std::async(std::launch::async, [&] {
      grpc::ClientContext ctx;
      ctx.set_deadline(std::chrono::system_clock::now() + 6s);
      EmptyTestReply reply;
      return server.stub->EmptyTest(&ctx, {}, &reply);
    }));
  }
  bool all_occupied = true;
  for (size_t i = 0; i < 15; ++i) all_occupied &= occupied.try_acquire_for(2s);
  EXPECT_TRUE(all_occupied);
  grpc::ClientContext fail_ctx;
  fail_ctx.set_deadline(std::chrono::system_clock::now() + 2s);
  FailComputeNodeReply fail;
  EXPECT_TRUE(server.stub->FailComputeNode(&fail_ctx, {}, &fail).ok());
  EXPECT_TRUE(fail.ok());
  release.set_value();
  for (auto& ordinary : ordinary_calls) EXPECT_TRUE(ordinary.get().ok());
  EXPECT_TRUE(install_next.get().ok());
  ASSERT_EQ(NextTag(cq), &followers[1]);
  EXPECT_EQ(followers[1].call->GetStatus()->error_code(),
            grpc::StatusCode::CANCELLED);
  EXPECT_EQ(outbox.PendingCount(), 1u);
  EXPECT_FALSE(followers[1].progress.CanSend(outbox.NextEditId() - 1, live[1]));
}

TEST(DeferredVersionInstallTest, RewindsOnlyRejectedFollower) {
  FollowerEditProgress repairing(8);
  FollowerEditProgress healthy(8);
  repairing.Start();
  healthy.Start();
  healthy.Finish();
  healthy.Ack(9, 9);
  repairing.Finish();
  repairing.Ack(6, 8);
  EXPECT_EQ(repairing.next_edit_id_to_send(), 7u);
  EXPECT_EQ(repairing.acked_watermark(), 8u);
  EXPECT_EQ(healthy.next_edit_id_to_send(), 10u);
  EXPECT_EQ(healthy.acked_watermark(), 9u);
}

TEST(DeferredVersionInstallTest, ShutdownSettlesAllParkedRpcKinds) {
  InstallTestState state;
  InstallTestServer server(&state);
  ClientCompletionQueue cq;
  const auto start = [&](auto prepare, const auto& request, auto* response,
                         grpc::ClientContext* ctx, grpc::Status* status) {
    ctx->set_deadline(std::chrono::system_clock::now() + 7s);
    auto call = (server.stub.get()->*prepare)(ctx, request, &cq);
    call->StartCall();
    call->Finish(response, status, response);
    return call;
  };
  std::array<grpc::ClientContext, 4> contexts;
  std::array<grpc::Status, 4> statuses;
  ReportFlushReply flush;
  CommitCompactionReply commit;
  GetSnapshotReply snapshot;
  WaitReArrangeSyncReply reshard;
  auto flush_call = start(&XzxzServiceTest::Stub::PrepareAsyncReportFlush,
                          ReportFlushArg{}, &flush, &contexts[0], &statuses[0]);
  auto commit_call =
      start(&XzxzServiceTest::Stub::PrepareAsyncCommitCompaction,
            CommitCompactionArg{}, &commit, &contexts[1], &statuses[1]);
  auto snapshot_call =
      start(&XzxzServiceTest::Stub::PrepareAsyncGetSnapshot, GetSnapshotArg{},
            &snapshot, &contexts[2], &statuses[2]);
  auto reshard_call =
      start(&XzxzServiceTest::Stub::PrepareAsyncWaitReArrangeSync,
            WaitReArrangeSyncArg{}, &reshard, &contexts[3], &statuses[3]);
  {
    std::unique_lock lock(state.mutex);
    ASSERT_TRUE(state.cv.wait_for(lock, 4s, [&] { return state.parked == 4; }));
  }
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + 2s);
  EmptyTestReply reply;
  ASSERT_TRUE(server.stub->EmptyTest(&ctx, {}, &reply).ok());

  state.Close();
  std::set<void*> completed;
  for (size_t i = 0; i < 4; ++i) completed.insert(NextTag(cq));
  EXPECT_EQ(completed, (std::set<void*>{&flush, &commit, &snapshot, &reshard}));
  for (const auto& status : statuses) EXPECT_TRUE(status.ok());
  const auto aborted = Status::Aborted("DB is shutting down");
  EXPECT_EQ(flush.status(), aborted.ToString());
  EXPECT_EQ(commit.status(), aborted.ToString());
  EXPECT_TRUE(GetWriteRpcDbStatus(snapshot).IsAborted());
  EXPECT_TRUE(Status::Decode(reshard.status()).IsAborted());
  EXPECT_EQ(state.settled, 4u);
}

}  // namespace

struct DeferredVersionInstallTestPeer {
  static void CheckExecutorDrain() {
    std::mutex mutex;
    DBImpl::ExecutorActivities activity;
    std::map<uint32_t, DBImpl::ConfirmedComputeFailure> failures;
    const DBImpl::ExecutorOwner owner{3, 14};
    auto flush_activity = std::make_shared<DBImpl::ExecutorActivity>(
        mutex, activity, failures, owner);
    auto commit_activity = std::make_shared<DBImpl::ExecutorActivity>(
        mutex, activity, failures, owner);
    ASSERT_TRUE(flush_activity->admitted());
    ASSERT_TRUE(commit_activity->admitted());

    auto flush_rpc = std::make_shared<XzGrpcDeferredCallState>();
    auto commit_rpc = std::make_shared<XzGrpcDeferredCallState>();
    size_t replies = 0;
    size_t transports = 0;
    auto finish_transport = [&] {
      std::unique_lock lock(mutex);
      EXPECT_FALSE(activity.WaitForIdle(lock, owner, 0s));
      ++transports;
    };
    flush_rpc->finish = finish_transport;
    commit_rpc->finish = finish_transport;
    const auto reply = [&](const Status& status) {
      EXPECT_TRUE(status.IsAborted());
      std::unique_lock lock(mutex);
      EXPECT_FALSE(activity.WaitForIdle(lock, owner, 0s));
      ++replies;
    };
    auto flush = std::make_shared<DeferredDbRpc>(
        XzGrpcDeferredCompletion(flush_rpc), reply);
    auto commit = std::make_shared<DeferredDbRpc>(
        XzGrpcDeferredCompletion(commit_rpc), reply);
    auto settle_flush = DBImpl::ExecutorActivity::HoldUntilSettled(
        std::move(flush_activity),
        [flush](const Status& s) { flush->Complete(s); });
    auto settle_commit = DBImpl::ExecutorActivity::HoldUntilSettled(
        std::move(commit_activity),
        [commit](const Status& s) { commit->Complete(s); });
    flush_rpc->MarkProcessReturned();
    commit_rpc->MarkProcessReturned();
    {
      std::unique_lock lock(mutex);
      failures.emplace(owner.first, DBImpl::ConfirmedComputeFailure{
                                        owner.first, owner.second, 1});
      EXPECT_FALSE(activity.WaitForIdle(lock, owner, 0s));
    }
    auto fenced = std::make_shared<DBImpl::ExecutorActivity>(mutex, activity,
                                                             failures, owner);
    EXPECT_FALSE(fenced->admitted());

    const auto status = Status::Aborted("executor fenced");
    settle_flush(status);
    flush->Complete(status);
    {
      std::unique_lock lock(mutex);
      EXPECT_FALSE(activity.WaitForIdle(lock, owner, 0s));
    }
    settle_commit(status);
    commit->Complete(status);
    {
      std::unique_lock lock(mutex);
      EXPECT_TRUE(activity.WaitForIdle(lock, owner, 0s));
    }
    EXPECT_EQ(replies, 2u);
    EXPECT_EQ(transports, 2u);
  }
};

TEST(DeferredVersionInstallTest, ExecutorFenceWaitsForInstallSettlement) {
  DeferredVersionInstallTestPeer::CheckExecutorDrain();
}

}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
