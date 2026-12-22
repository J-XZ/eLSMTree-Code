#include "client/elsm_client.h"

#include <grpcpp/grpcpp.h>
#include <absl/cleanup/cleanup.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <iostream>
#include <linux/futex.h>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <sstream>
#include <sys/syscall.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <utility>

#include "db/reshard_plan.h"
#include "db/shard_ranges.h"
#include "db/write_rpc_status.h"
#include "xz_grpc_retry.h"
#include "xzxz.grpc.pb.h"

namespace leveldb {

namespace {
using Stub = XzxzServiceTest::Stub;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;
using Dead = std::optional<uint32_t>;
using Deadline = Clock::time_point;

uint64_t NewSession() {
  std::random_device random;
  uint64_t id;
  do {
    id = (uint64_t(random()) << 32) | random();
  } while (!id);
  return id;
}

Status Closed() { return Status::Aborted("client closed"); }

void SetHandle(const XzSnapshot::Owner& pin, RpcObjectHandlePb* handle) {
  handle->set_epoch(pin.handle_epoch);
  handle->set_id(pin.handle_id);
  handle->set_generation(pin.handle_generation);
}

struct OpGate {
  static constexpr size_t kStripes = 64;
  struct alignas(64) Stripe {
    std::atomic<int64_t> active{0};
  };
  std::array<Stripe, kStripes> stripes{};
  std::atomic<bool> closing{false};

  struct Guard {
    OpGate* gate;
    size_t stripe;
    bool ok = false;
    explicit Guard(OpGate& g) : gate(&g) {
      static std::atomic<size_t> next_stripe{0};
      thread_local size_t slot =
          next_stripe.fetch_add(1, std::memory_order_relaxed) & (kStripes - 1);
      stripe = slot;
      if (gate->closing.load(std::memory_order_acquire)) return;
      gate->stripes[stripe].active.fetch_add(1, std::memory_order_seq_cst);
      if (gate->closing.load(std::memory_order_seq_cst)) {
        gate->stripes[stripe].active.fetch_sub(1, std::memory_order_release);
        return;
      }
      ok = true;
    }
    ~Guard() {
      if (ok)
        gate->stripes[stripe].active.fetch_sub(1, std::memory_order_release);
    }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;
  };

  void Drain() {
    int spins = 0;
    for (;;) {
      int64_t total = 0;
      for (const auto& s : stripes)
        total += s.active.load(std::memory_order_acquire);
      if (total == 0) return;
      if (++spins < 64)
        std::this_thread::yield();
      else
        std::this_thread::sleep_for(100us);
    }
  }
};

struct WriteGate {
  static constexpr uint32_t kDefaultMaxPermits = 8;
  static constexpr uint32_t kPermitMask = 0xFFu;
  static constexpr uint32_t kGenStep = 1u << 8;
  std::atomic<uint32_t> state;
  std::atomic<uint32_t> waiters{0};

  static_assert(sizeof(std::atomic<uint32_t>) == sizeof(uint32_t));
  static_assert(std::atomic<uint32_t>::is_always_lock_free);

  explicit WriteGate(uint32_t max_permits = kDefaultMaxPermits)
      : state(std::clamp(max_permits, 1u, kPermitMask)) {}

  bool TryAcquireFast() {
    uint32_t cur = state.load(std::memory_order_acquire);
    while ((cur & kPermitMask) > 0) {
      if (state.compare_exchange_weak(cur, cur - 1, std::memory_order_acquire,
                                      std::memory_order_relaxed)) {
        return true;
      }
    }
    return false;
  }

  void Release() {
    state.fetch_add(1, std::memory_order_seq_cst);
    if (waiters.load(std::memory_order_seq_cst) > 0) {
      syscall(SYS_futex, &state, FUTEX_WAKE_PRIVATE, 1, nullptr, nullptr, 0);
    }
  }

  void WakeAll() {
    state.fetch_add(kGenStep, std::memory_order_seq_cst);
    if (waiters.load(std::memory_order_seq_cst) > 0) {
      syscall(SYS_futex, &state, FUTEX_WAKE_PRIVATE, INT_MAX, nullptr, nullptr,
              0);
    }
  }

  template <class ShouldStop>
  bool WaitAcquire(Deadline deadline, ShouldStop&& should_stop) {
    waiters.fetch_add(1, std::memory_order_seq_cst);
    absl::Cleanup leave = [&] {
      waiters.fetch_sub(1, std::memory_order_release);
    };
    for (;;) {
      if (should_stop()) return false;
      uint32_t cur = state.load(std::memory_order_seq_cst);
      if ((cur & kPermitMask) > 0) {
        if (state.compare_exchange_weak(cur, cur - 1, std::memory_order_acquire,
                                        std::memory_order_relaxed)) {
          return true;
        }
        continue;
      }
      if (should_stop()) return false;
      const auto now = Clock::now();
      if (now >= deadline) return false;
      const auto rem =
          std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now);
      struct timespec ts{rem.count() / 1000000000, rem.count() % 1000000000};
      syscall(SYS_futex, &state, FUTEX_WAIT_PRIVATE, cur, &ts, nullptr, 0);
    }
  }
};

struct Endpoint {
  std::string address;
  uint64_t boot;
  std::once_flag init;
  std::vector<std::unique_ptr<Stub>> stubs;
  std::atomic<size_t> next_async{0};
  WriteGate writes;
  std::atomic<int> active_flights{0};
  std::atomic<uint64_t> flight_seq{0};
  std::once_flag open;
  std::atomic<bool> leased{false};
  explicit Endpoint(std::string addr, uint64_t incarnation,
                    uint32_t max_writes = WriteGate::kDefaultMaxPermits)
      : address(std::move(addr)), boot(incarnation), writes(max_writes) {}
};
using Peer = std::shared_ptr<Endpoint>;

struct WritePermit {
  WriteGate* held = nullptr;

  WritePermit() = default;
  WritePermit(const WritePermit&) = delete;
  WritePermit& operator=(const WritePermit&) = delete;
  ~WritePermit() { Release(); }

  void Release() {
    if (held) std::exchange(held, nullptr)->Release();
  }
};

struct Event {
  std::mutex mu;
  std::condition_variable cv;
  bool done = false;
  bool ok = false;
  grpc::ClientContext context;
  grpc::Status status;

  void Complete(bool success) {
    std::lock_guard lock(mu);
    ok = success;
    done = true;
    cv.notify_one();
  }

  Status Wait() {
    std::unique_lock lock(mu);
    cv.wait(lock, [&] { return done; });
    if (ok && status.ok()) return Status::OK();
    return Status::IOError(status.error_message());
  }
};

template <class Reply>
struct Call : Event {
  Reply reply;
  Peer peer;
  std::unique_ptr<grpc::ClientAsyncResponseReader<Reply>> reader;
};

struct Routes {
  uint64_t authority;
  uint64_t membership;
  uint64_t version;
  std::vector<ShardRouteEntry> entries;
  std::vector<Peer> peers;
  Peer main;
};
using Map = std::shared_ptr<const Routes>;

auto SourceIdentity(const HandoffSource& s) {
  return std::tie(s.source_node_id, s.source_boot_inc, s.old_shard_epoch,
                  s.min_key_include, s.max_key_not_include, s.cutoff_seq);
}

auto MainIdentity(const Routes& map) {
  const auto& main = map.entries.front();
  return std::tie(map.authority, main.physical_node_id, main.boot_inc,
                  main.rpc_endpoint, map.membership);
}

auto OwnerIdentity(const ShardRouteEntry& entry) {
  return std::tie(entry.physical_node_id, entry.boot_inc, entry.shard_epoch);
}

bool SameMapping(const ShardRouteEntry& a, const ShardRouteEntry& b) {
  return OwnerIdentity(a) == OwnerIdentity(b) &&
         a.rpc_endpoint == b.rpc_endpoint &&
         a.min_user_key_include == b.min_user_key_include &&
         a.max_user_key_not_include == b.max_user_key_not_include;
}

struct Need {
  Map observed;
  int owner;
  int history = -1;
  uint64_t min_epoch = 0;
  uint64_t generation = 0;
  enum Mode { kWait, kRefresh, kConflict } mode = kWait;

  const ShardRouteEntry& Target() const { return observed->entries[owner]; }
  const HandoffSource& Source() const {
    return Target().handoff_sources[history];
  }

  auto Group() const {
    return std::tuple(MainIdentity(*observed), OwnerIdentity(Target()),
                      history >= 0);
  }

  bool operator<(const Need& other) const {
    if (auto order = Group() <=> other.Group(); order != 0) return order < 0;
    if (history >= 0)
      return SourceIdentity(Source()) < SourceIdentity(other.Source());
    return std::tie(min_epoch, generation, mode) <
           std::tie(other.min_epoch, other.generation, other.mode);
  }

  void SetWait(RouteWait* wait) const {
    wait->set_authority_epoch(observed->authority);
    wait->set_membership_epoch(observed->membership);
    wait->set_observed_routing_version(observed->version);
    wait->set_owner_node_id(Target().physical_node_id);
    wait->set_owner_boot_inc(Target().boot_inc);
    wait->set_observed_shard_epoch(Target().shard_epoch);
    if (history < 0) {
      wait->set_min_shard_epoch(min_epoch);
      if (generation) wait->set_target_generation(generation);
    } else {
      const auto& source = Source();
      auto* retired = wait->mutable_retired_source();
      retired->set_source_node_id(source.source_node_id);
      retired->set_source_boot_inc(source.source_boot_inc);
      retired->set_old_shard_epoch(source.old_shard_epoch);
      retired->set_min_key_include(source.min_key_include);
      retired->set_max_key_not_include(source.max_key_not_include);
      retired->set_cutoff_seq(source.cutoff_seq);
    }
  }

  bool Satisfied(const Map& map, Slice key) const {
    if (map == observed) return false;
    if (map->authority != observed->authority) return true;
    const auto& route = *FindRangeOwner(map->entries, key);
    if (route.physical_node_id != Target().physical_node_id) {
      if (history >= 0) return true;
      return std::none_of(
          map->entries.begin(), map->entries.end(), [&](const auto& entry) {
            return entry.physical_node_id == Target().physical_node_id &&
                   entry.boot_inc == Target().boot_inc &&
                   entry.shard_epoch < min_epoch;
          });
    }
    if (route.boot_inc != Target().boot_inc) return true;
    if (history < 0) return route.shard_epoch >= min_epoch;
    return std::none_of(route.handoff_sources.begin(),
                        route.handoff_sources.end(), [&](const auto& source) {
                          return SourceIdentity(source) ==
                                 SourceIdentity(Source());
                        });
  }

  bool Cancelled(const Map& map, Slice key, uint64_t proof) const {
    return generation && proof == generation &&
           map->authority == observed->authority &&
           SameMapping(Target(), *FindRangeOwner(map->entries, key));
  }
};

struct Flight {
  std::condition_variable cv;
  bool done = false;
  uint64_t cancelled_generation = 0;
  Status result;
};

struct Failure {
  enum Kind { kDead, kReject, kReselect, kLostAck } kind;
  uint32_t index;
  Need need{};
  std::shared_ptr<Flight> flight;
  explicit Failure(Kind k, uint32_t i = 0) : kind(k), index(i) {}
  explicit Failure(Need n, std::shared_ptr<Flight> f = {})
      : kind(kReject), index(0), need(std::move(n)), flight(std::move(f)) {}
};
using Failed = std::optional<Failure>;

Status PointRejection(const Map& map, int index, RpcErrorCode code,
                      const ShardRoutingDelta& delta, Failed* failed) {
  const auto& owner = map->entries[index];
  const bool mismatch =
      (delta.has_responding_node_id() &&
       delta.responding_node_id() != owner.physical_node_id) ||
      (delta.has_responding_boot_inc() &&
       delta.responding_boot_inc() != owner.boot_inc);
  const bool matched = !mismatch && delta.has_responding_node_id() &&
                       delta.has_responding_boot_inc();
  Need need{map, index};
  if (code == RPC_SHARD_SEALING_NOT_APPLIED) {
    if (!matched || !delta.has_target_generation() ||
        !delta.target_generation() || !delta.has_target_shard_epoch() ||
        delta.target_shard_epoch() <= owner.shard_epoch ||
        delta.shard_epoch() != owner.shard_epoch ||
        delta.min_key_include() != owner.min_user_key_include ||
        delta.max_key_not_include() != owner.max_user_key_not_include)
      return Status::OutcomeUnknown("invalid sealing rejection");
    need.min_epoch = delta.target_shard_epoch();
    need.generation = delta.target_generation();
  } else {
    if (delta.has_target_generation() || delta.has_target_shard_epoch())
      return Status::OutcomeUnknown("inconsistent stale rejection");
    if (owner.shard_epoch == UINT64_MAX)
      return Status::Corruption("shard epoch exhausted");
    need.min_epoch = matched && delta.shard_epoch() > owner.shard_epoch
                         ? delta.shard_epoch()
                         : owner.shard_epoch + 1;
    if (mismatch) need.mode = Need::kRefresh;
    if (matched && delta.shard_epoch() == owner.shard_epoch &&
        (delta.min_key_include() != owner.min_user_key_include ||
         delta.max_key_not_include() != owner.max_user_key_not_include))
      need.mode = Need::kConflict;
  }
  failed->emplace(std::move(need));
  return Status::OK();
}

Status RoutingTimeout() {
  return Status::UnavailableView("routing refresh timeout");
}

std::chrono::milliseconds PointTimeout(Deadline deadline) {
  if (deadline == Deadline{}) return 30s;
  return std::min(30000ms, std::chrono::ceil<std::chrono::milliseconds>(
                               deadline - Clock::now()));
}

}  // namespace

struct ElsMClient::Impl : std::enable_shared_from_this<Impl> {
  Config config;
  ChannelFactory factory;
  const uint64_t session = NewSession();
  inline static std::atomic<uint64_t> next_instance{1};
  const uint64_t instance = next_instance.fetch_add(1);
  OpGate gate;
  std::once_flag shutdown;
  std::vector<std::unique_ptr<grpc::CompletionQueue>> cqs;
  std::atomic<size_t> next_cq{0};
  std::vector<std::thread> workers;
  std::mutex mu;
  std::condition_variable changed;
  bool stop = false;
  std::thread heartbeat;
  reshard::Sender samples;
  std::vector<Peer> seeds;
  std::vector<std::weak_ptr<Endpoint>> tracked_endpoints;
  Map current;
  std::map<Need, std::shared_ptr<Flight>> flights;
  std::set<std::shared_ptr<grpc::ClientContext>> route_calls;
  std::atomic<uint64_t> revision{0};
  std::atomic<uint64_t> capture_id{1};

  struct ReshardStallBucket {
    uint64_t from_ver = 0;
    uint64_t first_rt_ns = 0;
    uint64_t write_ops = 0;
    uint64_t max_write_stall_us = 0;
    uint64_t max_write_park_us = 0;
    uint64_t max_write_refresh_us = 0;
    uint64_t max_write_total_us = 0;
    uint64_t read_ops = 0;
    uint64_t max_read_stall_us = 0;
    uint64_t max_read_park_us = 0;
    uint64_t max_read_refresh_us = 0;
    uint64_t max_read_total_us = 0;
  };
  std::mutex stall_mu;
  std::map<uint64_t, ReshardStallBucket> stall_buckets;

  void RecordReshardStall(bool write, uint64_t from_ver, uint64_t to_ver,
                          uint64_t stall_us, uint64_t park_us,
                          uint64_t refresh_us, uint64_t total_us) {
    const uint64_t rt_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    std::lock_guard lock(stall_mu);
    auto& b = stall_buckets[to_ver];
    if (b.first_rt_ns == 0) {
      b.from_ver = from_ver;
      b.first_rt_ns = rt_ns;
    }
    if (write) {
      ++b.write_ops;
      b.max_write_stall_us = std::max(b.max_write_stall_us, stall_us);
      b.max_write_park_us = std::max(b.max_write_park_us, park_us);
      b.max_write_refresh_us = std::max(b.max_write_refresh_us, refresh_us);
      b.max_write_total_us = std::max(b.max_write_total_us, total_us);
    } else {
      ++b.read_ops;
      b.max_read_stall_us = std::max(b.max_read_stall_us, stall_us);
      b.max_read_park_us = std::max(b.max_read_park_us, park_us);
      b.max_read_refresh_us = std::max(b.max_read_refresh_us, refresh_us);
      b.max_read_total_us = std::max(b.max_read_total_us, total_us);
    }
  }

  Peer MakeEndpoint(std::string addr, uint64_t incarnation) {
    const uint32_t max_writes = config.max_inflight_writes_per_node
                                    ? config.max_inflight_writes_per_node
                                    : WriteGate::kDefaultMaxPermits;
    auto peer =
        std::make_shared<Endpoint>(std::move(addr), incarnation, max_writes);
    tracked_endpoints.erase(
        std::remove_if(
            tracked_endpoints.begin(), tracked_endpoints.end(),
            [](const std::weak_ptr<Endpoint>& w) { return w.expired(); }),
        tracked_endpoints.end());
    tracked_endpoints.push_back(peer);
    return peer;
  }

  explicit Impl(Config c, ChannelFactory f)
      : config(std::move(c)), factory(std::move(f)) {
    if (!config.keepalive_ms) {
      config.keepalive_ms = std::max<uint64_t>(1, config.session_ttl_ms / 3);
    }
    if (config.keepalive_ms > 3600000) config.keepalive_ms = 3600000;
    for (const auto& address : config.main_addrs) {
      std::istringstream list(address);
      for (std::string seed; std::getline(list, seed, ',');)
        if (!seed.empty()) seeds.push_back(MakeEndpoint(seed, 0));
    }
    const unsigned cq_cnt = std::clamp(config.cq_threads, 1u, 64u);
    cqs.reserve(cq_cnt);
    workers.reserve(cq_cnt);
    for (unsigned i = 0; i < cq_cnt; ++i) {
      cqs.push_back(std::make_unique<grpc::CompletionQueue>());
      grpc::CompletionQueue* q = cqs.back().get();
      workers.emplace_back([q] {
        void* tag;
        bool ok;
        while (q->Next(&tag, &ok)) static_cast<Event*>(tag)->Complete(ok);
      });
    }
    if (config.enable_sampling)
      samples.Start([this](reshard::Batch batch) {
        const auto& map = CachedRef();
        if (!map) return;
        ReportClientSamplesArg request;
        for (auto& item : batch) {
          auto* sample = request.add_samples();
          sample->set_key(std::move(item.key));
          sample->set_op_type(item.write);
          sample->set_delay_ns(item.delay);
          sample->set_node_id(item.node);
          sample->set_shard_epoch(item.epoch);
        }
        Call<ReportClientSamplesReply> call;
        Start(call, map->main, &Stub::AsyncReportClientSamples, request, 1s);
        call.Wait();
      });
  }

  Stub* PickStub(const Peer& peer, bool round_robin = false) {
    std::call_once(peer->init, [&] {
      const unsigned count = std::max(1u, config.channels_per_endpoint);
      peer->stubs.reserve(count);
      for (unsigned i = 0; i < count; ++i) {
        peer->stubs.push_back(XzxzServiceTest::NewStub(factory(peer->address)));
      }
    });
    if (peer->stubs.size() == 1) return peer->stubs[0].get();
    if (round_robin) {
      return peer
          ->stubs[peer->next_async.fetch_add(1, std::memory_order_relaxed) %
                  peer->stubs.size()]
          .get();
    }
    static std::atomic<size_t> next_lane{0};
    thread_local size_t lane =
        next_lane.fetch_add(1, std::memory_order_relaxed);
    return peer->stubs[lane % peer->stubs.size()].get();
  }

  template <class Reply, class Method, class Request>
  grpc::Status SyncRpc(const Peer& peer, Method method, const Request& request,
                       Reply* reply, std::chrono::milliseconds timeout = 30s) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + timeout);
    return (PickStub(peer)->*method)(&context, request, reply);
  }

  template <class Reply, class Method, class Request>
  void Start(Call<Reply>& call, const Peer& peer, Method method,
             const Request& request, std::chrono::milliseconds timeout = 30s) {
    Stub* stub = PickStub(peer, true);
    grpc::CompletionQueue* q =
        cqs[next_cq.fetch_add(1, std::memory_order_relaxed) % cqs.size()].get();
    call.peer = peer;
    call.context.set_deadline(std::chrono::system_clock::now() + timeout);
    call.reader = (stub->*method)(&call.context, request, q);
    call.reader->Finish(&call.reply, &call.status, static_cast<Event*>(&call));
  }

  template <class Arg, class Reply, class Method>
  void Sessions(const Map& map, Method method) {
    Arg request;
    request.set_session_id(session);
    std::vector<std::unique_ptr<Call<Reply>>> calls;
    for (auto& peer : map->peers) {
      if (!peer->leased) continue;
      auto& call = calls.emplace_back(std::make_unique<Call<Reply>>());
      Start(*call, peer, method, request,
            std::chrono::milliseconds(
                std::min<uint64_t>(1000, config.keepalive_ms)));
    }
    for (auto& call : calls) {
      if (call->Wait().ok() && call->reply.code() == RPC_UNAVAILABLE_VIEW)
        call->peer->leased = false;
    }
  }

  void EnsureHeartbeatStarted() {
    std::lock_guard lock(mu);
    if (stop || heartbeat.joinable()) return;
    heartbeat = std::thread([this] {
      std::unique_lock lk(mu);
      while (!changed.wait_for(lk,
                               std::chrono::milliseconds(config.keepalive_ms),
                               [this] { return stop; })) {
        auto map = current;
        lk.unlock();
        if (map)
          Sessions<KeepAliveSessionArg, KeepAliveSessionReply>(
              map, &Stub::AsyncKeepAliveSession);
        lk.lock();
      }
    });
  }

  Status Lease(const Peer& peer) {
    Status result;
    std::call_once(peer->open, [&] {
      OpenSessionArg arg;
      arg.set_session_id(session);
      arg.set_ttl_ms(config.session_ttl_ms);
      arg.set_boot_inc(peer->boot);
      OpenSessionReply reply;
      const auto grpc_status = SyncRpc(peer, &Stub::OpenSession, arg, &reply);
      result = grpc_status.ok() ? GetWriteRpcDbStatus(reply)
                                : Status::IOError(grpc_status.error_message());
      peer->leased = result.ok();
    });
    if (!result.ok()) return result;
    if (!peer->leased) return Status::UnavailableView("session expired");
    EnsureHeartbeatStarted();
    return Status::OK();
  }

  std::vector<std::shared_ptr<Flight>> ActiveFlightsLocked() const {
    std::vector<std::shared_ptr<Flight>> active;
    active.reserve(flights.size());
    for (const auto& [need, flight] : flights) active.push_back(flight);
    return active;
  }

  void Close() {
    std::call_once(shutdown, [&] {
      gate.closing.store(true, std::memory_order_seq_cst);
      {
        std::vector<std::shared_ptr<Flight>> active;
        std::vector<Peer> peers;
        decltype(route_calls) calls;
        {
          std::lock_guard lock(mu);
          active = ActiveFlightsLocked();
          for (const auto& weak : tracked_endpoints) {
            if (auto peer = weak.lock()) peers.push_back(std::move(peer));
          }
          calls.swap(route_calls);
        }
        for (const auto& peer : peers) peer->writes.WakeAll();
        for (const auto& flight : active) flight->cv.notify_all();
        for (const auto& call : calls) call->TryCancel();
      }
      gate.Drain();
      {
        std::lock_guard lock(mu);
        stop = true;
      }
      changed.notify_one();
      if (heartbeat.joinable()) heartbeat.join();
      if (current)
        Sessions<CloseSessionArg, CloseSessionReply>(current,
                                                     &Stub::AsyncCloseSession);
      samples.Stop();
      for (auto& q : cqs) q->Shutdown();
      for (auto& worker : workers) worker.join();
      Map retired;
      std::vector<std::weak_ptr<Endpoint>> to_clear;
      {
        std::lock_guard lock(mu);
        retired.swap(current);
        to_clear.swap(tracked_endpoints);
      }
      for (auto& weak : to_clear) {
        if (auto peer = weak.lock()) peer->stubs.clear();
      }
      seeds.clear();
      {
        std::lock_guard lock(stall_mu);
        for (const auto& [to_ver, b] : stall_buckets) {
          const uint64_t max_stall =
              std::max(b.max_write_stall_us, b.max_read_stall_us);
          const uint64_t max_total =
              std::max(b.max_write_total_us, b.max_read_total_us);
          std::cout << "client_reshard_stall from_ver=" << b.from_ver
                    << " to_ver=" << to_ver << " write_ops=" << b.write_ops
                    << " max_write_stall_us=" << b.max_write_stall_us
                    << " max_write_park_us=" << b.max_write_park_us
                    << " max_write_refresh_us=" << b.max_write_refresh_us
                    << " max_write_total_us=" << b.max_write_total_us
                    << " read_ops=" << b.read_ops
                    << " max_read_stall_us=" << b.max_read_stall_us
                    << " max_read_park_us=" << b.max_read_park_us
                    << " max_read_refresh_us=" << b.max_read_refresh_us
                    << " max_read_total_us=" << b.max_read_total_us
                    << " max_fg_stall_us=" << max_stall
                    << " max_fg_total_us=" << max_total
                    << " first_rt_ns=" << b.first_rt_ns << std::endl;
        }
      }
    });
  }

  struct Local {
    uint64_t instance = 0;
    uint64_t revision = 0;
    Map map;
  };

  static Local& Cache() {
    thread_local Local local;
    return local;
  }

  void Reload(Local& local) {
    std::lock_guard lock(mu);
    local.instance = instance;
    local.revision = revision.load(std::memory_order_relaxed);
    local.map = current;
  }

  const Map& CachedRef() {
    auto& local = Cache();
    if (local.instance != instance || !local.map ||
        local.revision != revision.load(std::memory_order_acquire))
      Reload(local);
    return local.map;
  }

  Map Cached() { return CachedRef(); }

  Status Install(const RoutingTable& table, uint64_t authority) {
    auto next = std::make_shared<Routes>();
    next->membership = table.membership_epoch();
    next->version = table.routing_commit_version();
    next->authority = authority;
    std::map<uint32_t, int> indices;
    for (const auto& entry : table.entries()) {
      const int i = next->entries.size();
      if (!entry.boot_inc() || entry.rpc_endpoint().empty() ||
          !indices.emplace(entry.node_id(), i).second) {
        return Status::Corruption("invalid shard endpoint");
      }
      next->entries.push_back({i, entry.node_id(), entry.min_key_include(),
                               entry.max_key_not_include(), entry.shard_epoch(),
                               entry.boot_inc(), entry.rpc_endpoint()});
    }
    for (auto& route : next->entries) {
      for (const auto& source :
           table.entries(route.node_index).handoff_sources()) {
        auto it = indices.find(source.source_node_id());
        if (it == indices.end() ||
            next->entries[it->second].boot_inc != source.source_boot_inc()) {
          return Status::UnavailableView("handoff source changed");
        }
        route.handoff_sources.push_back(
            {source.source_node_id(), source.source_boot_inc(),
             source.old_shard_epoch(), source.min_key_include(),
             source.max_key_not_include(), source.cutoff_seq(), it->second});
      }
    }
    if (!ValidShardRanges(next->entries))
      return Status::Corruption("invalid shard ranges");
    Map retired;
    std::vector<std::shared_ptr<Flight>> active;
    {
      std::lock_guard lock(mu);
      if (gate.closing.load(std::memory_order_acquire)) return Closed();
      if (current &&
          std::tie(next->authority, next->membership, next->version) <
              std::tie(current->authority, current->membership,
                       current->version))
        return Status::OK();
      if (current && next->membership == current->membership &&
          next->authority == current->authority) {
        if (next->entries.size() != current->entries.size())
          return Status::Corruption("invalid routing membership");
        bool equivalent = next->version == current->version;
        for (const auto& prior : current->entries) {
          auto found = indices.find(prior.physical_node_id);
          if (found == indices.end())
            return Status::Corruption("missing routing member");
          auto& route = next->entries[found->second];
          if (route.boot_inc != prior.boot_inc ||
              route.rpc_endpoint != prior.rpc_endpoint)
            return Status::Corruption(
                "routing member changed without membership change");
          if (route.shard_epoch < prior.shard_epoch) return Status::OK();
          if (route.shard_epoch != prior.shard_epoch) {
            equivalent = false;
            continue;
          }
          if (route.min_user_key_include != prior.min_user_key_include ||
              route.max_user_key_not_include != prior.max_user_key_not_include)
            return Status::Corruption("conflicting shard range");
          auto& sources = route.handoff_sources;
          const auto& old = prior.handoff_sources;
          if (old.empty())
            sources.clear();
          else if (sources.empty())
            equivalent = false;
          else if (!std::equal(sources.begin(), sources.end(), old.begin(),
                               old.end(), [](const auto& a, const auto& b) {
                                 return SourceIdentity(a) == SourceIdentity(b);
                               }))
            return Status::Corruption("conflicting handoff sources");
        }
        if (equivalent) return Status::OK();
      }
      for (auto& route : next->entries) {
        Peer peer;
        if (current) {
          for (auto& old : current->peers) {
            if (old->boot == route.boot_inc &&
                old->address == route.rpc_endpoint)
              peer = old;
          }
        }
        if (!peer) peer = MakeEndpoint(route.rpc_endpoint, route.boot_inc);
        next->peers.push_back(std::move(peer));
      }
      next->main = next->peers.front();
      retired = std::exchange(current, std::move(next));
      revision.fetch_add(1, std::memory_order_seq_cst);
      active = ActiveFlightsLocked();
    }
    if (retired) {
      for (const auto& peer : retired->peers) peer->writes.WakeAll();
    }
    for (const auto& flight : active) flight->cv.notify_all();
    return Status::OK();
  }

  template <class Reply, class Method, class Request>
  grpc::Status RouteRpc(const Peer& peer, Method method, const Request& request,
                        Reply* reply, Deadline deadline) {
    auto context = std::make_shared<grpc::ClientContext>();
    const auto now = Clock::now();
    if (now >= deadline)
      return {grpc::StatusCode::DEADLINE_EXCEEDED, "routing refresh timeout"};
    context->set_deadline(std::chrono::system_clock::now() + (deadline - now));
    {
      std::lock_guard lock(mu);
      if (gate.closing.load(std::memory_order_acquire))
        return {grpc::StatusCode::CANCELLED, "client closed"};
      route_calls.insert(context);
    }
    absl::Cleanup unregister = [&] {
      std::lock_guard lock(mu);
      route_calls.erase(context);
    };
    return (PickStub(peer)->*method)(context.get(), request, reply);
  }

  Status Refresh(const Map& observed = {}, Dead dead = {},
                 Deadline deadline = Clock::now() + 120s,
                 const Need* need = nullptr, uint64_t* cancelled = nullptr) {
    if (gate.closing.load(std::memory_order_acquire)) return Closed();
    if (seeds.empty() || config.keepalive_ms >= config.session_ttl_ms ||
        config.session_ttl_ms > 3600000)
      return Status::InvalidArgument("invalid client configuration");
    const Map prior = observed ? observed : Cached();
    GetRoutingTableArg arg;
    if (need && need->mode == Need::kWait)
      need->SetWait(arg.mutable_wait_route());
    if (dead) {
      for (auto& route : observed->entries) {
        if (route.physical_node_id == *dead) {
          arg.set_wait_dead_node_id(*dead);
          arg.set_wait_dead_boot_inc(route.boot_inc);
        }
      }
    }
    bool replace_main = false;
    auto fetch = [&](const Peer& main, const GetMainAuthorityReply* ready) {
      GetRoutingTableReply reply;
      const auto limit = std::min(deadline, Clock::now() + (dead ? 120s : 5s));
      const auto rpc =
          RouteRpc(main, &Stub::GetRoutingTable, arg, &reply, limit);
      if (gate.closing.load(std::memory_order_acquire)) return Closed();
      if (Clock::now() >= deadline) return RoutingTimeout();
      if (!rpc.ok()) {
        if (arg.has_wait_route() &&
            rpc.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED)
          return Status::OK();
        replace_main = rpc.error_code() == grpc::StatusCode::UNAVAILABLE;
        return Status::IOError(rpc.error_message());
      }
      auto status = Status::Decode(reply.status());
      if (arg.has_wait_route()) {
        if (status.IsAborted() && Clock::now() >= limit) return Status::OK();
        if ((status.ok() || status.IsUnavailableView()) &&
            reply.has_authority_epoch() &&
            reply.authority_epoch() != arg.wait_route().authority_epoch()) {
          replace_main = true;
          return Status::UnavailableView("routing authority changed");
        }
        if (status.ok() && !reply.has_authority_epoch())
          return Status::Corruption("missing routing authority");
      }
      if (!status.ok()) return status;
      const auto& table = reply.table();
      if (!table.entries_size())
        return Status::Corruption("missing main route");
      const auto& first = table.entries(0);
      if (first.rpc_endpoint().empty() || !first.boot_inc())
        return Status::Corruption("invalid main route");
      if (first.rpc_endpoint() != main->address ||
          first.node_id() != (ready
                                  ? ready->main_node_id()
                                  : prior->entries.front().physical_node_id) ||
          first.boot_inc() !=
              (ready ? ready->main_boot_inc() : prior->main->boot)) {
        replace_main = true;
        return Status::UnavailableView("main changed during refresh");
      }
      if (reply.has_cancelled_generation()) {
        if (!arg.has_wait_route() || !need->generation ||
            reply.cancelled_generation() != need->generation)
          return Status::Corruption("invalid routing cancellation");
        const auto& owner = need->Target();
        if (std::none_of(table.entries().begin(), table.entries().end(),
                         [&](const auto& entry) {
                           return entry.node_id() == owner.physical_node_id &&
                                  entry.boot_inc() == owner.boot_inc &&
                                  entry.shard_epoch() == owner.shard_epoch &&
                                  entry.min_key_include() ==
                                      owner.min_user_key_include &&
                                  entry.max_key_not_include() ==
                                      owner.max_user_key_not_include;
                         }))
          return Status::Corruption("cancelled owner changed");
      }
      status =
          Install(table, ready ? ready->authority_epoch() : prior->authority);
      if (status.ok() && reply.has_cancelled_generation())
        *cancelled = reply.cancelled_generation();
      return status;
    };
    GetMainAuthorityArg request;
    request.set_wait_ready(true);
    std::vector<Peer> candidates;
    if (prior) {
      const auto& old = prior->entries.front();
      if (dead != old.physical_node_id) {
        auto status = fetch(prior->main, nullptr);
        if (!replace_main) return status;
        if (need) {
          arg.clear_wait_route();
          std::lock_guard lock(mu);
          if (current != prior) return Status::OK();
        }
      }
      request.set_wait_old_node_id(old.physical_node_id);
      request.set_wait_old_boot_inc(old.boot_inc);
      request.set_min_authority_epoch(prior->authority);
      if (!dead && !need) {
        arg.set_wait_dead_node_id(old.physical_node_id);
        arg.set_wait_dead_boot_inc(old.boot_inc);
      }
      candidates.assign(prior->peers.begin() + 1, prior->peers.end());
    }
    candidates.insert(candidates.end(), seeds.begin(), seeds.end());
    Status status = Status::UnavailableView("no ready main");
    for (const auto& seed : candidates) {
      GetMainAuthorityReply ready;
      const auto limit =
          prior ? deadline : std::min(deadline, Clock::now() + 5s);
      const auto rpc =
          RouteRpc(seed, &Stub::GetMainAuthority, request, &ready, limit);
      if (gate.closing.load(std::memory_order_acquire)) return Closed();
      if (Clock::now() >= deadline) return RoutingTimeout();
      if (!rpc.ok() || ready.status() || !ready.ready() ||
          ready.main_rpc_endpoint().empty() || !ready.main_boot_inc() ||
          !ready.authority_epoch() ||
          ready.authority_epoch() < request.min_authority_epoch() ||
          (prior && ready.main_node_id() == request.wait_old_node_id() &&
           ready.main_boot_inc() == request.wait_old_boot_inc()))
        continue;
      Peer main = seed;
      if (main->address != ready.main_rpc_endpoint()) {
        std::lock_guard lock(mu);
        main = MakeEndpoint(ready.main_rpc_endpoint(), ready.main_boot_inc());
      }
      replace_main = false;
      status = fetch(main, &ready);
      if (!replace_main) break;
    }
    return status;
  }

  Status Ready(Map& map) {
    if (gate.closing.load(std::memory_order_acquire)) return Closed();
    map = Cached();
    if (map) return Status::OK();
    auto status = Refresh();
    if (status.ok()) map = Cached();
    return status;
  }

  template <class Reply, class Method, class Arg>
  Status Read(const Map& map, int index, Method method, const Arg& arg,
              Reply* reply, Dead* failed, Deadline deadline = {}) {
    const auto timeout = PointTimeout(deadline);
    if (timeout <= 0ms) return RoutingTimeout();
    const auto grpc_status =
        SyncRpc(map->peers[index], method, arg, reply, timeout);
    if (!grpc_status.ok()) {
      const auto code = grpc_status.error_code();
      if (failed && (code == grpc::StatusCode::UNAVAILABLE ||
                     code == grpc::StatusCode::CANCELLED ||
                     code == grpc::StatusCode::DEADLINE_EXCEEDED)) {
        *failed = map->entries[index].physical_node_id;
        return Status::UnavailableView("read owner unavailable");
      }
      return Status::IOError(grpc_status.error_message());
    }
    return GetWriteRpcDbStatus(*reply);
  }

  void Lead(std::unique_lock<std::mutex>& lock, const Need& need, Slice key,
            Deadline deadline, const std::shared_ptr<Flight>& flight,
            const Peer& wake_peer) {
    bool woke = false;
    absl::Cleanup finish = [&] {
      if (!lock.owns_lock()) lock.lock();
      flight->done = true;
      auto it = flights.find(need);
      if (it != flights.end() && it->second == flight) flights.erase(it);
      if (wake_peer)
        wake_peer->active_flights.fetch_sub(1, std::memory_order_release);
      lock.unlock();
      if (wake_peer && !woke) wake_peer->writes.WakeAll();
      flight->cv.notify_all();
    };
    while (!gate.closing.load(std::memory_order_acquire) &&
           Clock::now() < deadline && !need.Satisfied(current, key)) {
      Map prior = current;
      uint64_t cancelled = 0;
      lock.unlock();
      if (wake_peer && !woke) {
        woke = true;
        wake_peer->writes.WakeAll();
      }
      auto status = Refresh(prior, {}, deadline, &need, &cancelled);
      lock.lock();
      if (status.ok() && need.mode == Need::kConflict)
        status = Status::Corruption("conflicting stale shard range");
      if (!status.ok() || cancelled || need.mode != Need::kWait) {
        flight->result = std::move(status);
        flight->cancelled_generation = cancelled;
        return;
      }
    }
    if (Clock::now() >= deadline) flight->result = RoutingTimeout();
  }

  Status RefreshAfterReject(Need need, Slice key, Deadline deadline,
                            WritePermit& permit,
                            std::shared_ptr<Flight> flight) {
    std::unique_lock lock(mu);
    for (;;) {
      if (gate.closing.load(std::memory_order_acquire)) return Closed();
      if (Clock::now() >= deadline) return RoutingTimeout();
      if (need.Satisfied(current, key)) return Status::OK();
      bool leader = false;
      Peer wake_peer;
      if (!flight) {
        auto [it, inserted] = flights.try_emplace(need);
        if (inserted) {
          it->second = std::make_shared<Flight>();
          if (need.history < 0) {
            wake_peer = need.observed->peers[need.owner];
            wake_peer->active_flights.fetch_add(1, std::memory_order_seq_cst);
            wake_peer->flight_seq.fetch_add(1, std::memory_order_seq_cst);
          }
          leader = true;
        }
        flight = it->second;
      }
      permit.Release();
      if (leader) {
        Lead(lock, need, key, deadline, flight, wake_peer);
        lock.lock();
      } else {
        flight->cv.wait_until(lock, deadline, [&] {
          return flight->done || gate.closing.load(std::memory_order_acquire) ||
                 need.Satisfied(current, key);
        });
      }
      if (gate.closing.load(std::memory_order_acquire)) return Closed();
      if (Clock::now() >= deadline) return RoutingTimeout();
      if (need.Satisfied(current, key)) return Status::OK();
      if (!flight->result.ok()) return flight->result;
      if (need.Cancelled(current, key, flight->cancelled_generation))
        return Status::OK();
      need.mode = Need::kWait;
      flight.reset();
    }
  }

  auto PointFlightLocked(const Need& owner) {
    auto it = flights.lower_bound(owner);
    return it != flights.end() && it->first.Group() == owner.Group()
               ? it
               : flights.end();
  }

  Status QueueWrite(const Local& local, int i, Deadline deadline,
                    WritePermit& permit, Failed& failed) {
    auto& peer = local.map->peers[i];
    auto& writes = peer->writes;
    uint64_t seen_flight_seq = peer->flight_seq.load(std::memory_order_seq_cst);
    bool check_flights =
        peer->active_flights.load(std::memory_order_seq_cst) > 0;
    for (;;) {
      if (gate.closing.load(std::memory_order_seq_cst)) return Closed();
      const auto now = Clock::now();
      if (now >= deadline) return RoutingTimeout();
      if (revision.load(std::memory_order_seq_cst) != local.revision) {
        permit.Release();
        failed.emplace(Failure::kReselect);
        return Status::OK();
      }
      const uint64_t fseq = peer->flight_seq.load(std::memory_order_seq_cst);
      if (check_flights || fseq != seen_flight_seq) {
        seen_flight_seq = fseq;
        check_flights = false;
        std::lock_guard lock(mu);
        if (current != local.map)
          failed.emplace(Failure::kReselect);
        else if (auto it = PointFlightLocked({local.map, i});
                 it != flights.end())
          failed.emplace(it->first, it->second);
        if (failed) {
          permit.Release();
          return Status::OK();
        }
      }
      if (permit.held) return Status::OK();
      if (writes.WaitAcquire(deadline, [&] {
            return gate.closing.load(std::memory_order_seq_cst) ||
                   revision.load(std::memory_order_seq_cst) != local.revision ||
                   peer->flight_seq.load(std::memory_order_seq_cst) !=
                       seen_flight_seq;
          })) {
        permit.held = &writes;
      }
    }
  }

  template <bool write, class Operation>
  Status Point(Slice key, Operation operation) {
    OpGate::Guard guard(gate);
    if (!guard.ok) return Closed();
    auto& local = Cache();
    if constexpr (write) {
      if (local.instance != instance || !local.map) Reload(local);
    } else {
      CachedRef();
    }
    if (!local.map) {
      auto status = Refresh();
      if (!status.ok()) return status;
      if (!CachedRef()) return Closed();
    }
    thread_local unsigned count = std::random_device{}() % 50;
    const bool sample = config.enable_sampling && ++count % 50 == 0;
    const auto start = Clock::now();
    Clock::time_point deadline{};
    Deadline refresh_start{};
    bool had_stale = false;
    uint64_t stall_from_ver = 0;
    uint64_t stall_to_ver = 0;
    uint64_t stall_park_us = 0;
    uint64_t stall_refresh_us = 0;
    uint64_t stall_total_us = 0;
    for (;;) {
      const Map& map = local.map;
      const auto i = FindRangeOwner(map->entries, key)->node_index;
      Failed failed;
      WritePermit permit;
      Status status;
      if constexpr (write) {
        auto& writes = map->peers[i]->writes;
        if (writes.TryAcquireFast()) {
          permit.held = &writes;
          if (revision.load(std::memory_order_acquire) != local.revision)
            failed.emplace(Failure::kReselect);
        } else {
          if (deadline == Deadline{}) deadline = start + 120s;
          status = QueueWrite(local, i, deadline, permit, failed);
          if (!status.ok()) return status;
        }
      }
      if (!failed) {
        if (had_stale) {
          const auto ready = Clock::now();
          stall_refresh_us +=
              std::chrono::duration_cast<std::chrono::microseconds>(
                  ready - refresh_start)
                  .count();
          stall_total_us =
              std::chrono::duration_cast<std::chrono::microseconds>(ready -
                                                                    start)
                  .count();
          stall_to_ver = map->version;
          refresh_start = {};
        }
        if constexpr (write)
          status = operation(map, i, &failed, permit, deadline);
        else
          status = operation(map, i, &failed, deadline);
      }
      if (!failed && (write || !status.IsUnavailableView())) {
        if (had_stale && (status.ok() || status.IsNotFound())) {
          const auto total_us = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(
                  Clock::now() - start)
                  .count());
          RecordReshardStall(write, stall_from_ver, stall_to_ver,
                             stall_total_us, stall_park_us, stall_refresh_us,
                             total_us);
        }
        if (sample && map->entries.size() > 1 &&
            (status.ok() || status.IsNotFound())) {
          const auto delay =
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  Clock::now() - start);
          samples.Add({key.ToString(), write, uint64_t(delay.count()),
                       map->entries[i].physical_node_id,
                       map->entries[i].shard_epoch});
        }
        return status;
      }
      const auto now = Clock::now();
      if (deadline == Deadline{}) deadline = now + 120s;
      if (failed && failed->kind == Failure::kLostAck) {
        Refresh(map, {}, deadline);
        return status;
      }
      if (now >= deadline) return RoutingTimeout();
      const Map observed = map;
      Status refreshed;
      const bool rejected = failed && failed->kind != Failure::kDead;
      if (failed && failed->kind == Failure::kReselect) {
        permit.Release();
        Reload(local);
        if (SameMapping(observed->entries[i],
                        *FindRangeOwner(local.map->entries, key)))
          continue;
      } else if (rejected) {
        refreshed = RefreshAfterReject(std::move(failed->need), key, deadline,
                                       permit, std::move(failed->flight));
        permit.Release();
      } else {
        refreshed =
            Refresh(observed, failed ? Dead(failed->index) : Dead{}, deadline);
      }
      if (!refreshed.ok()) return refreshed;
      if (!CachedRef()) return Closed();
      if (rejected && !had_stale) {
        had_stale = true;
        stall_from_ver = observed->version;
        stall_park_us = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(now - start)
                .count());
      }
      if (had_stale && refresh_start == Deadline{}) refresh_start = now;
      if (!failed && local.map->membership == observed->membership &&
          local.map->version == observed->version)
        return status;
    }
  }

  template <class Reply, class Method, class Arg>
  Status Write(Slice key, Method method, Arg& arg) {
    arg.set_key(key.data(), key.size());
    return Point<true>(key, [&](const Map& map, size_t i, Failed* failed,
                                WritePermit& permit, Deadline deadline) {
      const auto timeout = PointTimeout(deadline);
      if (timeout <= 0ms) return RoutingTimeout();
      auto& peer = map->peers[i];
      arg.set_shard_epoch(map->entries[i].shard_epoch);
      Reply reply;
      const auto grpc_status = SyncRpc(peer, method, arg, &reply, timeout);
      if (grpc_status.ok() && (reply.code() == RPC_STALE_SHARD_EPOCH ||
                               reply.code() == RPC_SHARD_SEALING_NOT_APPLIED))
        return PointRejection(map, i, reply.code(), reply.routing_delta(),
                              failed);
      permit.Release();
      if (!grpc_status.ok()) {
        failed->emplace(Failure::kLostAck);
        return Status::OutcomeUnknown("write RPC failed",
                                      grpc_status.error_message());
      }
      return GetWriteRpcDbStatus(reply);
    });
  }

  Status GetOne(const Map& map, size_t index, Slice key,
                const ReadOptions& options, const XzSnapshot* snapshot,
                std::string* value, Failed* failed, Deadline deadline = {}) {
    const auto& routes = snapshot ? snapshot->routes : map->entries;
    const auto& route = routes[index];
    auto source =
        std::find_if(route.handoff_sources.begin(), route.handoff_sources.end(),
                     [&](const auto& s) {
                       return key.compare(s.min_key_include) >= 0 &&
                              (s.max_key_not_include.empty() ||
                               key.compare(s.max_key_not_include) < 0);
                     });
    const bool dual = source != route.handoff_sources.end();
    GetArg arg;
    arg.set_key(key.data(), key.size());
    arg.set_shard_epoch(route.shard_epoch);
    arg.set_mem_only(options.mem_only);
    arg.set_return_internal_record(snapshot || dual);
    arg.set_check_handoff_coverage(dual);
    if (snapshot || options.snapshot_sequence_number != UINT64_MAX) {
      arg.set_read_mode(SHARD_READ_SNAPSHOT);
      arg.set_snapshot_sequence_number(options.snapshot_sequence_number);
    }
    GetReply reply;
    auto read = [&](int target, uint64_t ceiling) {
      if (snapshot) {
        auto& pin = snapshot->owners[target];
        arg.set_session_id(session);
        arg.set_membership_epoch(snapshot->membership_epoch);
        arg.set_snapshot_sequence_number(std::min(pin.sequence, ceiling));
        SetHandle(pin, arg.mutable_snapshot_handle());
      }
      Dead dead;
      auto status = Read(map, target, &Stub::Get, arg, &reply, &dead, deadline);
      if (dead) failed->emplace(Failure::kDead, *dead);
      return status;
    };
    auto status = read(index, UINT64_MAX);
    if (!snapshot && (status.IsStaleShardEpoch() ||
                      (status.IsOutcomeUnknown() &&
                       reply.code() == RPC_SHARD_SEALING_NOT_APPLIED &&
                       arg.read_mode() == SHARD_READ_LATEST))) {
      return PointRejection(map, index, reply.code(), reply.routing_delta(),
                            failed);
    }
    if (status.ok() && dual && !reply.has_internal_record() &&
        !reply.handoff_covered()) {
      arg.set_check_handoff_coverage(false);
      arg.set_read_mode(SHARD_READ_HISTORY);
      arg.set_history_source_node_id(source->source_node_id);
      arg.set_history_source_boot_inc(source->source_boot_inc);
      arg.set_old_shard_epoch(source->old_shard_epoch);
      arg.set_cutoff_seq(source->cutoff_seq);
      arg.set_snapshot_sequence_number(
          std::min(source->cutoff_seq, options.snapshot_sequence_number));
      status = read(source->source_node_index, source->cutoff_seq);
      if (status.IsStaleShardEpoch())
        failed->emplace(
            Need{map, int(index), int(source - route.handoff_sources.begin())});
    }
    if (status.ok() && (snapshot || dual) &&
        (!reply.has_internal_record() || reply.internal_record().deleted())) {
      status = Status::NotFound(Slice());
    }
    if (status.ok())
      *value = std::move(*reply.mutable_value());
    else if (status.IsNotFound())
      value->clear();
    return status;
  }

  struct ScanView {
    Impl& client;
    const Map& map;
    const std::vector<ShardRouteEntry>& nodes;
    int Compare(Slice a, Slice b) const { return a.compare(b); }
  };

  class ScanCursor {
   public:
    ScanCursor(const ShardRouteEntry& node, const ScanView& view)
        : node_(node), view_(view) {}

    Status Register(uint64_t ceiling, const Slice& start,
                    const std::string& upper, bool exclusive, uint64_t epoch,
                    const XzSnapshot* snapshot, const XzSnapshot::Owner* pin,
                    const HandoffSource* history,
                    std::optional<uint32_t>* failed) {
      auto lease = view_.client.Lease(view_.map->peers[node_.node_index]);
      if (!lease.ok()) {
        if (lease.IsIOError() && !lease.IsUnavailableView())
          *failed = node_.physical_node_id;
        return lease;
      }
      RegisterIteratorArg request;
      request.set_external_session(true);
      request.set_session_id(view_.client.session);
      request.set_min_key_include(start.data(), start.size());
      request.set_max_key_not_include(upper);
      request.set_exclusive_start(exclusive);
      request.set_shard_epoch(epoch);
      if (history) {
        request.set_read_mode(SHARD_READ_HISTORY);
        request.set_history_source_node_id(history->source_node_id);
        request.set_history_source_boot_inc(history->source_boot_inc);
        request.set_old_shard_epoch(history->old_shard_epoch);
        request.set_cutoff_seq(history->cutoff_seq);
      }
      if (pin) {
        if (!history) request.set_read_mode(SHARD_READ_SNAPSHOT);
        request.set_membership_epoch(snapshot->membership_epoch);
        request.set_snapshot_sequence_number(ceiling);
        SetHandle(*pin, request.mutable_snapshot_handle());
        snapshot_handle_ = request.snapshot_handle();
      }
      RegisterIteratorReply reply;
      auto status =
          view_.client.Read(view_.map, node_.node_index,
                            &Stub::RegisterIterator, request, &reply, failed);
      if (!status.ok()) return status;
      if (!reply.has_iterator() || !reply.iterator().id()) {
        return Status::Corruption("missing registered scan iterator");
      }
      handoff_covered = reply.handoff_covered();
      query_.mutable_iterator()->CopyFrom(reply.iterator());
      query_.set_session_id(view_.client.session);
      query_.set_sequence(std::min(ceiling, reply.sequence()));
      query_.set_key(start.data(), start.size());
      query_.set_exclusive_start(exclusive);
      query_.set_max_key_not_include(upper);
      query_.set_is_max_key_infinite(upper.empty());
      return Status::OK();
    }

    void ReadInternalRecords(std::optional<uint64_t> floor = std::nullopt) {
      query_.set_return_internal_records(true);
      if (floor) query_.set_exclusive_sequence_floor(*floor);
    }

    Status ReadPage(int len, std::optional<uint32_t>* failed) {
      query_.set_len(len);
      index = 0;
      auto status = view_.client.Read(view_.map, node_.node_index, &Stub::Scan,
                                      query_, &page, failed);
      if (!status.ok()) return status;
      if (page.has_more()) {
        if (!page.has_iterator() ||
            page.iterator().id() != query_.iterator().id() ||
            page.iterator().epoch() != query_.iterator().epoch() ||
            page.iterator().generation() != query_.iterator().generation()) {
          return Status::Corruption("invalid scan continuation");
        }
      } else {
        query_.clear_iterator();
      }
      return Status::OK();
    }

    bool HasIterator() const { return query_.has_iterator(); }

    Status Refill(int len, std::optional<uint32_t>* failed) {
      while (index == page.key_value_pair_list_size() && HasIterator()) {
        const auto status = ReadPage(len, failed);
        if (!status.ok()) return status;
      }
      return Status::OK();
    }

    ScanReply::KeyValuePair* Head() {
      return index < page.key_value_pair_list_size()
                 ? page.mutable_key_value_pair_list(index)
                 : nullptr;
    }

    void Release(Status* status, std::optional<uint32_t>* failed) {
      if (!HasIterator() || *failed == node_.physical_node_id) return;
      UnregisterIteratorArg release;
      release.mutable_iterator()->Swap(query_.mutable_iterator());
      release.set_session_id(view_.client.session);
      if (snapshot_handle_.id() != 0)
        *release.mutable_snapshot_handle() = snapshot_handle_;
      UnregisterIteratorReply reply;
      const auto cleanup = view_.client.Read(
          view_.map, node_.node_index, &Stub::UnregisterIterator, release,
          &reply, *failed ? nullptr : failed);
      if (status->ok() || (status->IsStaleShardEpoch() && !cleanup.ok()))
        *status = cleanup;
    }

    ScanReply page;
    int index = 0;
    bool handoff_covered = false;

   private:
    const ShardRouteEntry& node_;
    const ScanView& view_;
    ScanArg query_;
    RpcObjectHandlePb snapshot_handle_;
  };

  Status SnapshotView(const XzSnapshot& snapshot, Map& map) {
    if (snapshot.session_id != session ||
        gate.closing.load(std::memory_order_acquire)) {
      return Status::UnavailableView("wrong session");
    }
    auto status = Refresh();
    map = Cached();
    if (!status.ok() || !map || snapshot.membership_epoch != map->membership ||
        snapshot.routes.size() != map->entries.size() ||
        snapshot.owners.size() != snapshot.routes.size()) {
      return Status::UnavailableView("snapshot membership changed");
    }
    for (size_t i = 0; i < map->entries.size(); ++i) {
      if (map->entries[i].boot_inc != snapshot.routes[i].boot_inc ||
          map->entries[i].physical_node_id !=
              snapshot.routes[i].physical_node_id ||
          !map->peers[i]->leased)
        return Status::UnavailableView("snapshot owner retired");
    }
    return Status::OK();
  }

  Status Scan(const XzSnapshot* snapshot, uint64_t ceiling, Slice key, int len,
              std::vector<std::string>* keys,
              std::vector<std::string>* values) {
    OpGate::Guard guard(gate);
    if (!guard.ok) return Closed();
    Map map;
    auto status = snapshot ? SnapshotView(*snapshot, map) : Ready(map);
    if (!status.ok() || len <= 0) return status;
    const auto base = keys->size();
    const auto value_base = values->size();
    std::optional<std::string> resume, deleted;
    auto rollback = [&] {
      keys->resize(base);
      values->resize(value_base);
      resume.reset();
      deleted.reset();
    };
    const auto deadline = Clock::now() + 120s;
    for (;;) {
      Dead failed;
      const auto& routes = snapshot ? snapshot->routes : map->entries;
      ScanView view{*this, map, routes};
      status = ScanOwnerRanges<ScanCursor>(
          view, routes, snapshot, ceiling, resume ? Slice(*resume) : key,
          resume.has_value(), len - int(keys->size() - base), keys, values,
          &deleted, &failed);
      if (snapshot) {
        if (failed || status.IsStaleShardEpoch() ||
            !SnapshotView(*snapshot, map).ok()) {
          status = Status::UnavailableView("snapshot scan lost view");
        }
        if (!status.ok()) rollback();
        return status;
      }
      if (status.ok()) return status;
      if ((!failed && !status.IsStaleShardEpoch() &&
           !status.IsUnavailableView()) ||
          Clock::now() >= deadline) {
        rollback();
        return status;
      }
      if (failed)
        rollback();
      else if (deleted)
        resume = std::move(deleted);
      else if (keys->size() > base)
        resume = keys->back();
      deleted.reset();
      auto refresh = Refresh(map, failed);
      if (!refresh.ok()) {
        rollback();
        return refresh;
      }
      auto next = Cached();
      if (next->membership != map->membership)
        rollback();
      else if (status.IsUnavailableView() && !failed &&
               next->version == map->version) {
        rollback();
        return status;
      }
      map = std::move(next);
    }
  }

  Status Phase(const Map& map, std::vector<GetSnapshotArg>& requests,
               SnapshotPhase phase, XzSnapshot* snapshot, uint64_t* minimum) {
    std::vector<Call<GetSnapshotReply>> calls(requests.size());
    for (size_t i = 0; i < calls.size(); ++i) {
      auto& arg = requests[i];
      arg.set_phase(phase);
      if (phase == SNAPSHOT_RETAIN) arg.set_retain_through(*minimum);
      Start(calls[i], map->peers[i], &Stub::AsyncGetSnapshot, arg,
            phase == SNAPSHOT_RELEASE ? 1s : 30s);
    }
    Status result;
    for (size_t i = 0; i < calls.size(); ++i) {
      auto& call = calls[i];
      auto status = call.Wait();
      auto& reply = call.reply;
      if (status.ok()) status = GetWriteRpcDbStatus(reply);
      if (status.ok() && phase == SNAPSHOT_PIN) {
        const auto& h = reply.snapshot_handle();
        if (!h.id())
          status = Status::Corruption("missing pin");
        else {
          *requests[i].mutable_snapshot_handle() = h;
          snapshot->owners[i] = {0, h.epoch(), h.id(), h.generation()};
        }
      }
      if (status.ok() && phase == SNAPSHOT_CAPTURE) {
        if (reply.membership_epoch() != map->membership ||
            reply.shard_epoch() != map->entries[i].shard_epoch) {
          status = Status::UnavailableView("snapshot capture changed");
        }
        snapshot->owners[i].sequence = reply.sequence_number();
        *minimum = std::min(*minimum, reply.sequence_number());
        if (reply.handoff_finished())
          snapshot->routes[i].handoff_sources.clear();
      }
      if (result.ok() && !status.ok()) result = status;
    }
    if (phase == SNAPSHOT_CAPTURE && result.ok()) {
      for (const auto& route : snapshot->routes) {
        for (const auto& source : route.handoff_sources) {
          if (calls[source.source_node_index].reply.handoff_finished()) {
            return Status::StaleShardEpoch("handoff retired during capture");
          }
        }
      }
    }
    return result;
  }

  const XzSnapshot* Capture() {
    OpGate::Guard guard(gate);
    if (!guard.ok) return nullptr;
    for (int attempt = 0; attempt < 3; ++attempt) {
      if (!Refresh().ok()) break;
      auto map = Cached();
      auto snapshot = std::make_unique<XzSnapshot>();
      snapshot->routes = map->entries;
      snapshot->owners.resize(map->entries.size());
      snapshot->session_id = session;
      snapshot->membership_epoch = map->membership;
      snapshot->routing_commit_version = map->version;
      const auto id = capture_id.fetch_add(1);
      std::vector<GetSnapshotArg> requests(map->entries.size());
      for (const auto& route : map->entries) {
        if (!Lease(map->peers[route.node_index]).ok()) return nullptr;
        auto& arg = requests[route.node_index];
        arg.set_session_id(session);
        arg.set_external_session(true);
        arg.set_capture_id(id);
        arg.set_membership_epoch(map->membership);
        arg.set_shard_epoch(route.shard_epoch);
        arg.set_boot_inc(route.boot_inc);
      }
      uint64_t minimum = UINT64_MAX;
      Status status;
      for (auto step : {SNAPSHOT_PIN, SNAPSHOT_CAPTURE, SNAPSHOT_RETAIN}) {
        status = Phase(map, requests, step, snapshot.get(), &minimum);
        if (!status.ok()) break;
        Map latest;
        status = SnapshotView(*snapshot, latest);
        if (!status.ok()) break;
      }
      if (status.ok()) {
        snapshot->release_pins = [self = weak_from_this(), map,
                                  args = std::move(requests)]() mutable {
          if (auto client = self.lock()) {
            OpGate::Guard lock(client->gate);
            if (lock.ok)
              client->Phase(map, args, SNAPSHOT_RELEASE, nullptr, nullptr);
          }
        };
        return snapshot.release();
      }
      Phase(map, requests, SNAPSHOT_RELEASE, nullptr, nullptr);
      if (!status.IsStaleShardEpoch() && !status.IsAborted()) break;
    }
    return nullptr;
  }

  template <class Reply, class Method, class Arg>
  Status Control(Method method, const Arg& arg, Reply* reply,
                 std::chrono::milliseconds timeout = 30s) {
    OpGate::Guard guard(gate);
    if (!guard.ok) return Closed();
    Map map;
    auto status = Ready(map);
    if (!status.ok()) return status;
    const auto grpc_status = SyncRpc(map->main, method, arg, reply, timeout);
    if (!grpc_status.ok()) {
      Refresh(map);
      return Status::IOError(grpc_status.error_message());
    }
    return GetWriteRpcDbStatus(*reply);
  }
};

ElsMClient::ElsMClient(Config config)
    : ElsMClient(std::move(config), [](const std::string& address) {
        grpc::ChannelArguments args;
        args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
        args.SetMaxReceiveMessageSize(-1);
        args.SetMaxSendMessageSize(-1);
        args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
        return grpc::CreateCustomChannel(
            address, grpc::InsecureChannelCredentials(), args);
      }) {}

ElsMClient::ElsMClient(Config config, ChannelFactory factory)
    : impl_(std::make_shared<Impl>(std::move(config), std::move(factory))) {}

ElsMClient::~ElsMClient() { Close(); }
void ElsMClient::Close() { impl_->Close(); }

ElsMClient::TestRoutingState ElsMClient::TEST_RoutingState() const {
  std::lock_guard lock(impl_->mu);
  return {impl_->revision.load(std::memory_order_relaxed),
          impl_->current.use_count(),
          impl_->flights.size() == 1
              ? impl_->flights.begin()->second.use_count()
              : 0};
}

Status ElsMClient::TEST_WaitForPointFlight(Slice key, uint64_t timeout_ms) {
  OpGate::Guard guard(impl_->gate);
  if (!guard.ok) return Closed();
  auto map = impl_->Cached();
  Need need{map, FindRangeOwner(map->entries, key)->node_index};
  std::shared_ptr<Flight> flight;
  {
    std::lock_guard lock(impl_->mu);
    auto it = impl_->PointFlightLocked(need);
    if (it == impl_->flights.end()) return Status::NotFound("no point flight");
    need = it->first;
    flight = it->second;
  }
  WritePermit permit;
  return impl_->RefreshAfterReject(
      std::move(need), key,
      Clock::now() + std::chrono::milliseconds(timeout_ms), permit,
      std::move(flight));
}

Status ElsMClient::Connect() {
  OpGate::Guard lock(impl_->gate);
  if (!lock.ok) return Closed();
  return impl_->Refresh();
}

Status ElsMClient::GetRoutingTable(std::vector<ShardRouteEntry>* routes) {
  OpGate::Guard lock(impl_->gate);
  if (!lock.ok) return Closed();
  auto status = impl_->Refresh();
  if (status.ok()) *routes = impl_->Cached()->entries;
  return status;
}

Status ElsMClient::Put(const WriteOptions&, Slice key, Slice value) {
  PutArg arg;
  arg.set_value(value.data(), value.size());
  return impl_->Write<PutReply>(key, &Stub::Put, arg);
}

Status ElsMClient::Delete(const WriteOptions&, Slice key) {
  DeleteArg arg;
  return impl_->Write<DeleteReply>(key, &Stub::Delete, arg);
}

Status ElsMClient::Get(const ReadOptions& options, Slice key,
                       std::string* value) {
  return impl_->Point<false>(
      key, [&](const Map& map, size_t i, Failed* failed, Deadline deadline) {
        return impl_->GetOne(map, i, key, options, nullptr, value, failed,
                             deadline);
      });
}

const XzSnapshot* ElsMClient::GetSnapshot() { return impl_->Capture(); }
void ElsMClient::ReleaseSnapshot(const XzSnapshot* snapshot) {
  delete snapshot;
}

Status ElsMClient::GetFromSnapshot(const XzSnapshot& snapshot, Slice key,
                                   std::string* value) {
  OpGate::Guard lock(impl_->gate);
  if (!lock.ok) return Closed();
  Map map;
  auto status = impl_->SnapshotView(snapshot, map);
  if (!status.ok()) return status;
  Failed failed;
  const auto* owner = FindRangeOwner(snapshot.routes, key);
  if (!owner) return Status::UnavailableView("invalid snapshot route");
  const auto i = owner->node_index;
  std::string result;
  status = impl_->GetOne(map, i, key, {}, &snapshot, &result, &failed);
  if (failed || status.IsStaleShardEpoch() ||
      !impl_->SnapshotView(snapshot, map).ok()) {
    return Status::UnavailableView("snapshot read lost view");
  }
  if (status.ok() || status.IsNotFound()) *value = std::move(result);
  return status;
}

Status ElsMClient::Scan(const ReadOptions& options, Slice key, int len,
                        std::vector<std::string>* keys,
                        std::vector<std::string>* values) {
  return impl_->Scan(nullptr, options.snapshot_sequence_number, key, len, keys,
                     values);
}

Status ElsMClient::ScanFromSnapshot(const XzSnapshot& snapshot, Slice key,
                                    int len, std::vector<std::string>* keys,
                                    std::vector<std::string>* values) {
  return impl_->Scan(&snapshot, UINT64_MAX, key, len, keys, values);
}

namespace {
Status ScanRows(ElsMClient& client, const ReadOptions& options,
                const XzSnapshot* snapshot, Slice key, int len,
                ElsMClient::Rows* rows) {
  std::vector<std::string> keys, values;
  auto status =
      snapshot ? client.ScanFromSnapshot(*snapshot, key, len, &keys, &values)
               : client.Scan(options, key, len, &keys, &values);
  if (status.ok()) {
    for (size_t i = 0; i < keys.size(); ++i)
      rows->emplace_back(std::move(keys[i]), std::move(values[i]));
  }
  return status;
}
}  // namespace

Status ElsMClient::ScanReplicaSlot(const std::string& owner_addr, int slot,
                                   const std::string& start_key,
                                   bool include_start, uint32_t limit,
                                   Rows* entries, bool* has_more,
                                   std::string* next_key) {
  if (owner_addr.empty() || slot < 0 || !limit || !entries || !has_more ||
      !next_key) {
    return Status::InvalidArgument("invalid replica scan arguments");
  }
  grpc::ChannelArguments args;
  args.SetMaxReceiveMessageSize(kXzGrpcMaxMessageBytes);
  auto stub = XzxzServiceTest::NewStub(grpc::CreateCustomChannel(
      owner_addr, grpc::InsecureChannelCredentials(), args));
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() +
                       kXzGrpcDefaultTimeout);
  ScanReplicaSlotArg request;
  request.set_slot(slot);
  request.set_start_key(start_key);
  request.set_include_start(include_start);
  request.set_limit(limit);
  ScanReplicaSlotReply reply;
  const auto rpc = stub->ScanReplicaSlot(&context, request, &reply);
  if (!rpc.ok()) return Status::IOError("ScanReplicaSlot", rpc.error_message());
  if (reply.status()) return Status::Decode(reply.status());
  entries->clear();
  for (auto& entry : *reply.mutable_entries()) {
    entries->emplace_back(std::move(*entry.mutable_key()),
                          std::move(*entry.mutable_value()));
  }
  *has_more = reply.has_more();
  *next_key = std::move(*reply.mutable_next_key());
  return Status::OK();
}

Status ElsMClient::Scan(const ReadOptions& options, Slice key, int len,
                        Rows* rows) {
  return ScanRows(*this, options, nullptr, key, len, rows);
}

Status ElsMClient::ScanFromSnapshot(const XzSnapshot& snapshot, Slice key,
                                    int len, Rows* rows) {
  return ScanRows(*this, {}, &snapshot, key, len, rows);
}

Status ElsMClient::GetDbProperty(std::string_view name, std::string* value) {
  GetDbPropertyArg arg;
  arg.set_name(name.data(), name.size());
  GetDbPropertyReply reply;
  auto status = impl_->Control(&Stub::GetDbProperty, arg, &reply);
  if (status.ok()) *value = std::move(*reply.mutable_value());
  return status;
}

Status ElsMClient::SetReplicationBatchSize(int size, bool post_failover) {
  SetReplicationBatchSizeArg arg;
  arg.set_batch_size(size);
  arg.set_post_failover(post_failover);
  SetReplicationBatchSizeReply reply;
  return impl_->Control(&Stub::SetReplicationBatchSize, arg, &reply);
}

Status ElsMClient::FlushPendingReplication(uint64_t ms) {
  if (ms > 86400000)
    return Status::InvalidArgument("replication timeout exceeds one day");
  FlushPendingReplicationArg arg;
  arg.set_timeout_ms(ms);
  FlushPendingReplicationReply reply;
  auto status = impl_->Control(&Stub::FlushPendingReplication, arg, &reply,
                               std::chrono::milliseconds(ms) + 1s);
  if (reply.timed_out()) return Status::Aborted("replication flush timed out");
  return status;
}

Status ElsMClient::FlushActiveMemTables() {
  FlushActiveMemTablesArg arg;
  FlushActiveMemTablesReply reply;
  return impl_->Control(&Stub::FlushActiveMemTables, arg, &reply,
                        std::chrono::seconds(600));
}
}  // namespace leveldb
