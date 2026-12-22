#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_sock_wrapper.h"
#include "gtest/gtest.h"
#include "my_signal.h"

#include <array>
#include <chrono>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

namespace spdk_env {
namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
using xz_rdma::XzSockWrapper;

void Increment(void* arg) { ++*static_cast<int*>(arg); }

TEST(XzRpcLifecycleTest, ConcurrentAppendInheritsFailureAndKeepsCleanup) {
  int successful = 0;
  int cleaned = 0;
  {
    my_signal::MySignal parent;
    parent.RegisterWaitFn(Increment, &successful);
    parent.RegisterCleanupFn(Increment, &cleaned);
    std::jthread fail([&] { parent.FailNotify(); });
    for (int i = 0; i < 200; ++i) parent.RegisterSubSignalLocked();
    fail.join();
    EXPECT_TRUE(parent.RegisterSubSignalLocked()->Failed());
    for (const auto& child : *parent.GetSubSignalList())
      EXPECT_TRUE(child->Failed());
    parent.Wait();
    parent.Wait();
  }
  EXPECT_EQ(cleaned, 1);
  EXPECT_EQ(successful, 0);

  {
    my_signal::MySignal signal;
    signal.RegisterWaitFn(Increment, &successful);
    signal.RegisterCleanupFn(Increment, &cleaned);
    EXPECT_FALSE(signal.WaitForMs(1));
    EXPECT_EQ(cleaned, 1);
    signal.Notify();
    EXPECT_TRUE(signal.WaitForMs(10));
  }
  EXPECT_EQ(cleaned, 2);
  EXPECT_EQ(successful, 1);
}

TEST(XzRpcLifecycleTest, RetirementFiltersPeerAndBootInstance) {
  XzRpcWorkerRetirePeers stale({"peer"}, Clock::now(), 42);
  XzRpcWorkerRetirePeers all({"peer"}, Clock::now(), 0);
  XzRpcQpState state;
  state.peer_ip = "peer";
  EXPECT_FALSE(stale.Matches(state));
  EXPECT_TRUE(all.Matches(state));
  state.peer_instance = 42;
  EXPECT_FALSE(stale.Matches(state));
  EXPECT_TRUE(all.Matches(state));
  state.peer_instance = 41;
  EXPECT_TRUE(stale.Matches(state));
  EXPECT_TRUE(all.Matches(state));
  state.peer_ip = "other";
  EXPECT_FALSE(stale.Matches(state));
  EXPECT_FALSE(all.Matches(state));
}

TEST(XzRpcLifecycleTest, ReadmitsReplacedStorageWithoutClearingOtherFailures) {
  const std::string ip = "10.10.1.8";
  const std::string other = "10.10.1.9";
  EXPECT_FALSE(XzSockWrapper::AnyServerUnreachable());
  XzSockWrapper::MarkServerUnreachable(ip);
  EXPECT_TRUE(XzSockWrapper::ServerUnreachable(ip));
  EXPECT_TRUE(XzSockWrapper::AnyServerUnreachable());
  XzSockWrapper::MarkServerUnreachable(other);
  XzSockWrapper::ClearServerUnreachable(ip);
  EXPECT_FALSE(XzSockWrapper::ServerUnreachable(ip));
  XzSockWrapper::ClearServerUnreachable(ip);
  EXPECT_TRUE(XzSockWrapper::ServerUnreachable(other));
  EXPECT_TRUE(XzSockWrapper::AnyServerUnreachable());
  XzSockWrapper::ClearServerUnreachable(other);
  EXPECT_FALSE(XzSockWrapper::AnyServerUnreachable());
}

TEST(XzRpcLifecycleTest, OnlyReadmitsNewComputeBootAfterDrain) {
  const std::string ip = "10.10.1.5";
  XzSockWrapper::BeginComputeDrain(ip, 41);
  EXPECT_TRUE(XzSockWrapper::ServerUnreachable(ip));
  EXPECT_FALSE(XzSockWrapper::AdmitPeer(ip, 42));
  EXPECT_FALSE(XzSockWrapper::ComputeBootDrained(ip, 41));
  XzSockWrapper::FinishComputeDrain(ip, 41);
  EXPECT_TRUE(XzSockWrapper::ComputeBootDrained(ip, 41));
  EXPECT_FALSE(XzSockWrapper::ServerUnreachable(ip));
  EXPECT_FALSE(XzSockWrapper::AdmitPeer(ip, 41));
  EXPECT_TRUE(XzSockWrapper::AdmitPeer(ip, 42));
  XzSockWrapper::MarkServerUnreachable(ip);
  XzSockWrapper::BeginComputeDrain(ip, 42);
  XzSockWrapper::FinishComputeDrain(ip, 42);
  EXPECT_TRUE(XzSockWrapper::ServerUnreachable(ip));
  EXPECT_FALSE(XzSockWrapper::AdmitPeer(ip, 43));
  XzSockWrapper::ClearServerUnreachable(ip);
}

TEST(XzRpcLifecycleTest, ConnectionFailureIsBounded) {
  const std::string unreachable = "127.0.0.2";
  XzSockWrapper::MarkServerUnreachable(unreachable);
  XzSockWrapper retired(false, 1, unreachable);
  const auto start = Clock::now();
  EXPECT_FALSE(retired.TryConnect(500));
  EXPECT_LT(Clock::now() - start, 50ms);
  XzSockWrapper::ClearServerUnreachable(unreachable);

  XzSockWrapper refused(false, 0, "127.0.0.1");
  const auto retry = Clock::now();
  EXPECT_FALSE(refused.TryConnect(50));
  EXPECT_LT(Clock::now() - retry, 500ms);
}

TEST(XzRpcLifecycleTest, ExactSocketTransferHandlesFragmentsEofAndTimeout) {
  int sockets[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets), 0);
  XzSockWrapper::SockWrapper receiver(sockets[0]);
  {
    XzSockWrapper::SockWrapper sender(sockets[1]);
    char payload[6]{};
    std::jthread send([&] {
      EXPECT_TRUE(sender.WriteExact("ab", 2, 500));
      EXPECT_TRUE(sender.WriteExact("cdef", 4, 500));
    });
    EXPECT_TRUE(receiver.ReadExact(payload, sizeof(payload), 500));
    EXPECT_EQ(std::string(payload, sizeof(payload)), "abcdef");
    send.join();
    EXPECT_FALSE(receiver.ReadExact(payload, 1, 10));

    std::string sent(2 * 1024 * 1024, 'x');
    std::string received(sent.size(), '\0');
    std::jthread drain([&] {
      EXPECT_TRUE(receiver.ReadExact(received.data(), received.size(), 1000));
    });
    EXPECT_TRUE(sender.WriteExact(sent.data(), sent.size(), 1000));
    drain.join();
    EXPECT_EQ(received, sent);
    EXPECT_FALSE(sender.WriteExact(sent.data(), sent.size(), 10));
  }
  std::array<char, 4096> remaining{};
  size_t partial = 0;
  ssize_t count;
  while ((count = recv(sockets[0], remaining.data(), remaining.size(),
                       MSG_DONTWAIT)) > 0) {
    partial += count;
  }
  EXPECT_EQ(count, 0);
  EXPECT_GT(partial, 0);
  EXPECT_LT(partial, 2u * 1024 * 1024);
  EXPECT_FALSE(receiver.ReadExact(remaining.data(), 1, 500));
}

TEST(XzRpcLifecycleTest, RetiredDoorbellFailsTheEntireChain) {
  auto state = std::make_shared<XzQpState>();
  state->retired.store(true);
  std::vector<XzIbvSendRequestWrap> requests;
  int fails = 0;
  int successes = 0;
  struct Counts {
    int& fails;
    int& successes;
  } counts{fails, successes};
  for (int i = 0; i < 3; ++i) {
    requests.emplace_back(
        XzIbMultiSgeWrap(1),
        [](void* arg) { ++static_cast<Counts*>(arg)->successes; }, &counts,
        [](void* arg, ibv_wc_status status) {
          EXPECT_EQ(status, IBV_WC_WR_FLUSH_ERR);
          ++static_cast<Counts*>(arg)->fails;
        });
  }
  XzIbMultiSendRequestWrap doorbell;
  for (auto& request : requests) doorbell.AppendWork(request);
  doorbell.SendDoorbell(state);
  EXPECT_EQ(fails, 3);
  EXPECT_EQ(successes, 0);
  EXPECT_EQ(state->active_posters.load(), 0);
  EXPECT_EQ(state->pending_sends.load(), 0);
}

TEST(XzRpcLifecycleTest, BdevDrainRequiresBothReadAndWriteCompletion) {
  PeerBdevInflight peer;
  peer.reads.fetch_add(1);
  peer.writes.fetch_add(1);
  EXPECT_FALSE(peer.WaitUntil(Clock::now() + 3ms));
  peer.writes.fetch_sub(1, std::memory_order_release);
  EXPECT_FALSE(peer.WaitUntil(Clock::now() + 3ms));
  peer.writes.fetch_add(1);
  peer.reads.fetch_sub(1, std::memory_order_release);
  EXPECT_FALSE(peer.WaitUntil(Clock::now() + 3ms));
  std::jthread finish([&] {
    std::this_thread::sleep_for(2ms);
    peer.writes.fetch_sub(1, std::memory_order_release);
  });
  EXPECT_TRUE(peer.WaitUntil(Clock::now() + 250ms));
}

TEST(XzRpcLifecycleTest, PrefetchTokensAreDistinctAndSweptByPeer) {
  FreeMemLedger ledger;
  const std::string peer_a = "compute-a";
  const std::string peer_b = "compute-b";
  const auto first = ledger.Register(peer_a, {}, nullptr);
  const auto second = ledger.Register(peer_a, {}, nullptr);
  const auto third = ledger.Register(peer_b, {}, nullptr);
  const auto fourth = ledger.Register(peer_a, {}, nullptr);
  EXPECT_NE(first, second);
  EXPECT_TRUE(ledger.ReleaseByToken(first, peer_a));
  EXPECT_FALSE(ledger.ReleaseByToken(first, peer_a));
  EXPECT_EQ(ledger.SweepPeer(peer_a), 2);
  EXPECT_FALSE(ledger.ReleaseByToken(second, peer_a));
  EXPECT_FALSE(ledger.ReleaseByToken(fourth, peer_a));
  EXPECT_FALSE(ledger.ReleaseByToken(third, peer_a));
  EXPECT_TRUE(ledger.ReleaseByToken(third, peer_b));
}

}  // namespace
}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
