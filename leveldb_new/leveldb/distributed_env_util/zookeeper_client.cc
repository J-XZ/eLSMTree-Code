#include "distributed_env_util/zookeeper_client.h"

#include <chrono>
#include "db/compaction_authority.h"
#include "util/coding.h"
#include <climits>
#include <utility>

#include "distributed_env_util/const_value.h"

#include "my_signal.h"
#include "xzxz.pb.h"

namespace leveldb {
std::string RoutingCheckpoint::Encode() const {
  RoutingCheckpointPb pb;
  auto* table = pb.mutable_table();
  table->set_membership_epoch(membership_epoch);
  table->set_routing_commit_version(routing_commit_version);
  pb.set_last_generation(last_generation);
  pb.set_settled_prefix_window_id(settled_prefix_window_id);
  for (auto id : settled_window_ids) pb.add_settled_window_ids(id);
  for (auto [owner, floor] : inherited_sequence_floor)
    (*pb.mutable_inherited_sequence_floor())[owner] = floor;
  for (auto [owner, epoch] : owner_max_issued_epoch)
    (*pb.mutable_owner_max_issued_epoch())[owner] = epoch;
  for (const auto& e : entries) {
    assert(e.handoff_sources.empty());
    auto* route = table->add_entries();
    route->set_node_id(e.physical_node_id);
    route->set_boot_inc(e.boot_inc);
    route->set_rpc_endpoint(e.rpc_endpoint);
    route->set_min_key_include(e.min_user_key_include);
    route->set_max_key_not_include(e.max_user_key_not_include);
    route->set_shard_epoch(e.shard_epoch);
    pb.add_writer_generations(e.writer_generation);
    pb.add_node_indices(e.node_index);
  }
  return pb.SerializeAsString();
}

Status RoutingCheckpoint::Decode(const std::string& data) {
  RoutingCheckpointPb pb;
  if (!pb.ParseFromString(data) || !pb.has_table() ||
      pb.table().entries_size() != pb.writer_generations_size() ||
      pb.node_indices_size() != pb.writer_generations_size() ||
      pb.settled_prefix_window_id() > pb.last_generation())
    return Status::Corruption("invalid routing checkpoint");
  RoutingCheckpoint next;
  next.membership_epoch = pb.table().membership_epoch();
  next.routing_commit_version = pb.table().routing_commit_version();
  next.last_generation = pb.last_generation();
  next.settled_prefix_window_id = pb.settled_prefix_window_id();
  for (auto id : pb.settled_window_ids()) {
    if (id <= next.settled_prefix_window_id || id > next.last_generation ||
        !next.settled_window_ids.insert(id).second)
      return Status::Corruption("invalid checkpoint coverage");
  }
  next.inherited_sequence_floor.insert(pb.inherited_sequence_floor().begin(),
                                       pb.inherited_sequence_floor().end());
  next.owner_max_issued_epoch.insert(pb.owner_max_issued_epoch().begin(),
                                     pb.owner_max_issued_epoch().end());
  std::set<uint32_t> owners;
  for (int i = 0; i < pb.table().entries_size(); ++i) {
    const auto& e = pb.table().entries(i);
    auto ceiling = next.owner_max_issued_epoch.find(e.node_id());
    if (!owners.insert(e.node_id()).second ||
        ceiling == next.owner_max_issued_epoch.end() ||
        ceiling->second < e.shard_epoch() ||
        pb.writer_generations(i) > next.last_generation ||
        !e.handoff_sources().empty() || pb.node_indices(i) > INT_MAX)
      return Status::Corruption("invalid checkpoint owner");
    next.entries.push_back({static_cast<int>(pb.node_indices(i)),
                            e.node_id(),
                            e.min_key_include(),
                            e.max_key_not_include(),
                            e.shard_epoch(),
                            e.boot_inc(),
                            e.rpc_endpoint(),
                            {},
                            pb.writer_generations(i)});
  }
  *this = std::move(next);
  return Status::OK();
}
}  // namespace leveldb

namespace spdk_env {
constexpr char kRoutingCheckpointPath[] = "/elsm/routing_checkpoint";

leveldb::Status ZookeeperClient::ReadRoutingCheckpoint(
    leveldb::RoutingCheckpoint* checkpoint, int32_t* version) {
  std::string data;
  auto s = GetNodeDataSyncWithStat(kRoutingCheckpointPath, &data, version);
  return s.ok() ? checkpoint->Decode(data) : s;
}

leveldb::Status ZookeeperClient::WriteRoutingCheckpoint(
    const leveldb::RoutingCheckpoint& checkpoint, int32_t authority_version,
    int32_t* version) {
  const bool create = *version < 0;
  std::vector<int32_t> versions;
  auto s =
      MultiSync({{ZkMultiOp::kCheck, kMainAuthorityPath, authority_version, {}},
                 {create ? ZkMultiOp::kCreate : ZkMultiOp::kSet,
                  kRoutingCheckpointPath, *version, checkpoint.Encode()}},
                &versions);
  if (s.ok()) *version = create ? 0 : versions.back();
  return s;
}

namespace {

constexpr int kMaxNodeDataBytes = 1024 * 1024;

template <class Context>
std::shared_ptr<Context> TakeRequest(const void* arg) {
  std::unique_ptr<const std::shared_ptr<Context>> holder(
      static_cast<const std::shared_ptr<Context>*>(arg));
  return *holder;
}

}  // namespace

struct ZookeeperClient::Session {
  ZookeeperClient* client;
  uint64_t generation;
  zhandle_t* early_handle = nullptr;
  int early_state = 0;
  PendingRequest uncertain_request;
  const void* uncertain_arg = nullptr;
  void (*reclaim_uncertain_arg)(const void*) = nullptr;
};

struct ZookeeperClient::Connection {
  static constexpr size_t kSharedSlots =
      kMaxInflightOps - kSealReservedSlots - kStagingReservedSlots;
  static constexpr size_t kSharedBytes =
      kMaxInflightBytes - kSealReservedBytes - kStagingReservedBytes;
  static constexpr size_t kMaxBackgroundSlots =
      kMaxInflightOps - kForegroundReservedSlots;

  struct Quota {
    size_t slots = 0;
    size_t bytes = 0;
  };

  struct Admission {
    Admission(std::shared_ptr<Connection> conn, Quota* quota, size_t bytes,
              bool background)
        : conn(std::move(conn)),
          quota(quota),
          bytes(bytes),
          background(background) {}
    Admission(Admission&&) = default;
    ~Admission() { Release(); }

    void Release() {
      if (conn) {
        conn->Release(quota, bytes, background);
        conn.reset();
      }
    }

    std::shared_ptr<Connection> conn;
    Quota* quota;
    size_t bytes;
    bool background;
  };

  std::mutex handle_mu;
  std::condition_variable session_cv;
  zhandle_t* handle = nullptr;
  std::unique_ptr<Session> session;
  std::atomic<uint64_t> handle_generation{0};
  std::atomic<ZkSessionState> state{ZkSessionState::kSuspended};
  std::atomic<uint64_t> epoch{0};
  std::atomic<int> timeout_ms{0};
  bool awaiting_connection = false;
  bool needs_reclaim = false;
  std::atomic<bool> stop{false};

  std::mutex inflight_mu;
  std::condition_variable inflight_cv;
  Quota shared;
  Quota staging;
  Quota seal;
  size_t background = 0;
  size_t waiters = 0;
  size_t foreground_waiters = 0;

  static size_t MaxRequestBytes(ZkRequestPriority priority) {
    switch (priority) {
      case ZkRequestPriority::kBackground:
        return kStagingReservedBytes;
      case ZkRequestPriority::kCommitCritical:
        return kSealReservedBytes;
      case ZkRequestPriority::kForeground:
        return kSharedBytes;
    }
    return 0;
  }

  Quota* AvailableQuota(ZkRequestPriority priority, size_t bytes) {
    if (priority == ZkRequestPriority::kCommitCritical) {
      return seal.slots < kSealReservedSlots &&
                     bytes <= kSealReservedBytes - seal.bytes
                 ? &seal
                 : nullptr;
    }
    if (priority == ZkRequestPriority::kBackground) {
      if (background == kMaxBackgroundSlots) return nullptr;
      if (staging.slots < kStagingReservedSlots &&
          bytes <= kStagingReservedBytes - staging.bytes) {
        return &staging;
      }
      if (foreground_waiters != 0) return nullptr;
    }
    return shared.slots < kSharedSlots && bytes <= kSharedBytes - shared.bytes
               ? &shared
               : nullptr;
  }

  Quota* Acquire(ZkRequestPriority priority, size_t bytes) {
    const bool bg = priority == ZkRequestPriority::kBackground;
    const bool fg = priority == ZkRequestPriority::kForeground;
    std::unique_lock<std::mutex> lock(inflight_mu);
    ++waiters;
    if (fg) ++foreground_waiters;
    Quota* quota = nullptr;
    inflight_cv.wait(lock, [&] {
      if (stop.load()) return true;
      quota = AvailableQuota(priority, bytes);
      return quota != nullptr;
    });
    --waiters;
    if (fg) --foreground_waiters;
    if (!quota) return nullptr;
    ++quota->slots;
    quota->bytes += bytes;
    if (bg) ++background;
    const bool notify = fg && foreground_waiters == 0 && waiters != 0 &&
                        shared.slots < kSharedSlots &&
                        shared.bytes < kSharedBytes;
    lock.unlock();
    if (notify) inflight_cv.notify_all();
    return quota;
  }

  void Release(Quota* quota, size_t bytes, bool bg) {
    bool notify;
    {
      std::lock_guard<std::mutex> lock(inflight_mu);
      --quota->slots;
      quota->bytes -= bytes;
      if (bg) --background;
      notify = waiters != 0;
    }
    if (notify) inflight_cv.notify_all();
  }

  bool Usable() const {
    return handle != nullptr && state.load() == ZkSessionState::kConnected;
  }

  void UpdateSession(zhandle_t* zh, int zoo_state) {
    const auto next = ZkSessionStateFromZooState(zoo_state);
    const auto previous = state.load();
    if (previous == ZkSessionState::kExpired) {
      return;
    }
    if (next == ZkSessionState::kConnected && previous != next) {
      timeout_ms.store(zoo_recv_timeout(zh));
      epoch.fetch_add(1);
    }
    state.store(next);
    if (next != ZkSessionState::kSuspended) awaiting_connection = false;
  }

  void Stop() {
    {
      std::scoped_lock lock(handle_mu, inflight_mu);
      stop.store(true);
    }
    session_cv.notify_all();
    inflight_cv.notify_all();
  }
};

struct ZookeeperClient::Request {
  explicit Request(Connection::Admission permit, std::string path = {},
                   const char* payload = nullptr, size_t size = 0)
      : permit(std::move(permit)), path(std::move(path)) {
    if (size != 0) data.assign(payload, size);
  }

  void Complete(leveldb::Status result, bool release_on_completion = false) {
    auto& conn = *permit.conn;
    if (result.ok()) {
      if (conn.stop.load()) {
        result = ZkStatusFromRc(ZCLOSING);
      } else if (generation != conn.handle_generation.load()) {
        result = ZkStatusFromRc(ZINVALIDSTATE);
      } else if (conn.state.load() == ZkSessionState::kExpired) {
        result = ZkStatusFromRc(ZSESSIONEXPIRED);
      }
    }
    status = std::move(result);
    completed = true;
    if (release_on_completion) permit.Release();
    done.Notify();
  }

  static void DataCallback(int rc, const char* value, int len, const Stat* stat,
                           const void* arg) {
    auto ctx = TakeRequest<Request>(arg);
    auto status = ZkStatusFromRc(rc);
    if (status.ok()) {
      if (stat == nullptr || len < -1 || len > kMaxNodeDataBytes ||
          (len > 0 && value == nullptr)) {
        status = leveldb::Status::Corruption("zk: invalid node data response");
      } else {
        if (len > 0) ctx->data.assign(value, len);
        ctx->null_data = len == -1;
        ctx->version = stat->version;
      }
    }
    ctx->Complete(std::move(status), true);
  }

  static void StatCallback(int rc, const Stat* stat, const void* arg) {
    auto ctx = TakeRequest<Request>(arg);
    auto status = ZkStatusFromRc(rc);
    if (status.ok()) {
      if (stat == nullptr) {
        status = leveldb::Status::Corruption("zk: missing node stat");
      } else {
        ctx->version = stat->version;
      }
    }
    ctx->Complete(std::move(status));
  }

  static void CreateStatCallback(int rc, const char*, const Stat* stat,
                                 const void* arg) {
    StatCallback(rc, stat, arg);
  }

  static void VoidCallback(int rc, const void* arg) {
    TakeRequest<Request>(arg)->Complete(ZkStatusFromRc(rc), true);
  }

  static void CreateCallback(int rc, const char*, const void* arg) {
    TakeRequest<Request>(arg)->Complete(ZkStatusFromRc(rc));
  }

  Connection::Admission permit;
  std::string path;
  std::string data;
  int32_t version = -1;
  bool null_data = false;
  my_signal::MySignal done;
  leveldb::Status status;
  bool completed = false;
  uint64_t generation = 0;
};

struct ZookeeperClient::ChildrenRequest : Request {
  using Request::Request;

  static void Callback(int rc, const String_vector* names, const Stat* stat,
                       const void* arg) {
    auto ctx = TakeRequest<ChildrenRequest>(arg);
    auto status = ZkStatusFromRc(rc);
    if (status.ok() && (names == nullptr || names->count < 0)) {
      status = leveldb::Status::Corruption("zk: invalid children response");
    }
    if (status.ok()) {
      ctx->children.reserve(names->count);
      for (int i = 0; i < names->count; ++i) {
        ctx->children.emplace_back(names->data[i]);
      }
      if (stat != nullptr) ctx->version = stat->cversion;
    }
    ctx->Complete(std::move(status));
  }

  static void NamesCallback(int rc, const String_vector* names,
                            const void* arg) {
    Callback(rc, names, nullptr, arg);
  }

  std::vector<std::string> children;
};

struct ZookeeperClient::MultiRequest : Request {
  MultiRequest(Connection::Admission permit,
               const std::vector<ZkMultiOp>& input)
      : Request(std::move(permit)),
        requests(input.size()),
        results(input.size()),
        stats(input.size()) {
    ops.reserve(input.size());
    for (const auto& op : input) {
      ops.push_back({op.type, kZkRootNode + op.path, op.version, op.data});
      const auto& owned = ops.back();
      const char* path = owned.path.c_str();
      auto* request = &requests[ops.size() - 1];
      switch (owned.type) {
        case ZkMultiOp::kCheck:
          zoo_check_op_init(request, path, owned.version);
          break;
        case ZkMultiOp::kCreate:
          zoo_create_op_init(request, path, owned.data.data(),
                             owned.data.size(), &ZOO_OPEN_ACL_UNSAFE, 0,
                             nullptr, 0);
          break;
        case ZkMultiOp::kSet:
          zoo_set_op_init(request, path, owned.data.data(), owned.data.size(),
                          owned.version, &stats[ops.size() - 1]);
          break;
        case ZkMultiOp::kDelete:
          zoo_delete_op_init(request, path, owned.version);
          break;
      }
    }
  }

  static void Callback(int rc, const void* arg) {
    TakeRequest<MultiRequest>(arg)->Complete(ZkStatusFromRc(rc));
  }

  std::vector<ZkMultiOp> ops;
  std::vector<zoo_op_t> requests;
  std::vector<zoo_op_result_t> results;
  std::vector<Stat> stats;
};

void ZookeeperClient::GlobalSessionWatcher(zhandle_t* zh, int type, int state,
                                           const char*, void* arg) {
  if (type != ZOO_SESSION_EVENT || zh == nullptr || arg == nullptr) return;
  auto* session = static_cast<Session*>(arg);
  session->client->OnSessionEvent(zh, session, state);
}

ZookeeperClient::ZookeeperClient(std::string server_host, int receive_timeout)
    : server_host_(std::move(server_host)),
      requested_timeout_ms_(receive_timeout),
      connection_(std::make_shared<Connection>()) {
  zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
  OpenHandle();
  reclaim_thread_ = std::thread([this] { ReclaimHandleLoop(); });
}

ZookeeperClient::~ZookeeperClient() {
  connection_->Stop();
  reclaim_thread_.join();
  CloseHandle();
}

ZkSessionState ZookeeperClient::SessionState() const {
  return connection_->state.load();
}

uint64_t ZookeeperClient::SessionEpoch() const {
  return connection_->epoch.load();
}

int ZookeeperClient::NegotiatedTimeoutMs() const {
  return connection_->timeout_ms.load();
}

void ZookeeperClient::OnSessionEvent(zhandle_t* zh, Session* session,
                                     int state) {
  auto& conn = *connection_;
  {
    std::lock_guard<std::mutex> lock(conn.handle_mu);
    if (conn.stop.load() || conn.session.get() != session ||
        conn.handle_generation.load() != session->generation) {
      return;
    }
    if (conn.handle == nullptr) {
      if (session->early_handle != zh ||
          ZkSessionStateFromZooState(session->early_state) !=
              ZkSessionState::kExpired) {
        session->early_handle = zh;
        session->early_state = state;
      }
      return;
    }
    if (conn.handle != zh) return;
    conn.UpdateSession(zh, state);
  }
  conn.session_cv.notify_all();
}

void ZookeeperClient::OpenHandle() {
  auto& conn = *connection_;
  Session* session;
  {
    std::lock_guard<std::mutex> lock(conn.handle_mu);
    if (conn.stop.load()) return;
    conn.needs_reclaim = false;
    conn.awaiting_connection = true;
    conn.state.store(ZkSessionState::kSuspended);
    conn.session = std::make_unique<Session>(
        Session{this, conn.handle_generation.fetch_add(1) + 1});
    session = conn.session.get();
  }

  zhandle_t* handle =
      zookeeper_init(server_host_.c_str(), GlobalSessionWatcher,
                     requested_timeout_ms_, nullptr, session, 0);
  {
    std::lock_guard<std::mutex> lock(conn.handle_mu);
    conn.handle = handle;
    if (handle == nullptr) {
      conn.session.reset();
      conn.awaiting_connection = false;
    } else if (!conn.stop.load() && session->early_handle == handle) {
      conn.UpdateSession(handle, session->early_state);
    }
  }
  conn.session_cv.notify_all();
}

void ZookeeperClient::CloseHandle() {
  auto& conn = *connection_;
  std::unique_ptr<Session> retired;
  zhandle_t* old;
  {
    std::lock_guard<std::mutex> lock(conn.handle_mu);
    old = std::exchange(conn.handle, nullptr);
    retired = std::move(conn.session);
    conn.handle_generation.fetch_add(1);
  }
  if (old != nullptr) zookeeper_close(old);
  if (retired && retired->uncertain_request &&
      !retired->uncertain_request->completed) {
    retired->reclaim_uncertain_arg(retired->uncertain_arg);
  }
}

void ZookeeperClient::ReclaimHandleLoop() {
  auto& conn = *connection_;
  std::unique_lock<std::mutex> lock(conn.handle_mu);
  while (!conn.stop.load()) {
    conn.session_cv.wait(
        lock, [&] { return conn.stop.load() || conn.needs_reclaim; });
    if (conn.stop.load()) break;
    lock.unlock();
    CloseHandle();
    OpenHandle();
    lock.lock();
  }
}

template <class Context, class SubmitFn, class... Args>
leveldb::Status ZookeeperClient::Submit(std::shared_ptr<Context>* pending,
                                        size_t bytes,
                                        ZkRequestPriority priority,
                                        SubmitFn submit, Args&&... args) {
  if (bytes > Connection::MaxRequestBytes(priority)) {
    return leveldb::Status::InvalidArgument("zk: request exceeds byte quota");
  }
  auto conn = connection_;
  {
    std::unique_lock<std::mutex> lock(conn->handle_mu);
    if (conn->awaiting_connection || conn->needs_reclaim) {
      conn->session_cv.wait_for(
          lock, std::chrono::milliseconds(kZkSuspendedWaitMs), [&] {
            return conn->stop.load() ||
                   (!conn->awaiting_connection && !conn->needs_reclaim);
          });
    }
    if (conn->stop.load()) return ZkStatusFromRc(ZCLOSING);
    if (conn->state.load() == ZkSessionState::kExpired) {
      return ZkStatusFromRc(ZSESSIONEXPIRED);
    }
    if (!conn->Usable()) return ZkStatusFromRc(ZINVALIDSTATE);
  }

  auto* quota = conn->Acquire(priority, bytes);
  if (!quota) return ZkStatusFromRc(ZCLOSING);
  Connection::Admission permit(conn, quota, bytes,
                               priority == ZkRequestPriority::kBackground);
  auto ctx =
      std::make_shared<Context>(std::move(permit), std::forward<Args>(args)...);
  auto* arg = new std::shared_ptr<Context>(ctx);
  int rc;
  {
    std::lock_guard<std::mutex> lock(conn->handle_mu);
    if (conn->stop.load()) {
      rc = ZCLOSING;
    } else if (conn->state.load() == ZkSessionState::kExpired) {
      rc = ZSESSIONEXPIRED;
    } else if (!conn->Usable()) {
      rc = ZINVALIDSTATE;
    } else {
      ctx->generation = conn->handle_generation.load();
      rc = submit(conn->handle, *ctx, arg);
      if (rc == ZMARSHALLINGERROR) {
        conn->session->uncertain_request = ctx;
        conn->session->uncertain_arg = arg;
        conn->session->reclaim_uncertain_arg = [](const void* pointer) {
          delete static_cast<const std::shared_ptr<Context>*>(pointer);
        };
        conn->state.store(ZkSessionState::kExpired);
        conn->needs_reclaim = true;
      }
    }
  }
  if (rc == ZMARSHALLINGERROR) {
    conn->session_cv.notify_all();
  } else if (rc == ZOK) {
    *pending = std::move(ctx);
  } else {
    delete arg;
  }
  return ZkStatusFromRc(rc);
}

leveldb::Status ZookeeperClient::Create_(const std::string& full_path,
                                         const char* data, int data_len,
                                         int flags, int32_t* out_version,
                                         ZkRequestPriority priority) {
  if (data_len < -1 || (data_len > 0 && data == nullptr)) {
    return leveldb::Status::InvalidArgument("zk: invalid create payload");
  }
  const size_t size = data_len > 0 ? data_len : 0;
  PendingRequest ctx;
  const auto status = Submit(
      &ctx, full_path.size() + size + 2, priority,
      [&](zhandle_t* handle, const Request& request, const void* arg) {
        if (out_version != nullptr) {
          return zoo_acreate2(handle, request.path.c_str(), request.data.data(),
                              data_len, &ZOO_OPEN_ACL_UNSAFE, flags,
                              Request::CreateStatCallback, arg);
        }
        return zoo_acreate(handle, request.path.c_str(), request.data.data(),
                           data_len, &ZOO_OPEN_ACL_UNSAFE, flags,
                           Request::CreateCallback, arg);
      },
      full_path, data, size);
  if (!status.ok()) return status;
  ctx->done.Wait();
  if (ctx->status.ok() && out_version != nullptr) *out_version = ctx->version;
  return ctx->status;
}

leveldb::Status ZookeeperClient::CreateNodeSync(const std::string& path,
                                                const char* data, int data_len,
                                                ZkRequestPriority priority) {
  return Create_(kZkRootNode + path, data, data_len, 0, nullptr, priority);
}

leveldb::Status ZookeeperClient::CreateEphemeralSync(
    const std::string& path, const std::string& data,
    ZkRequestPriority priority) {
  if (data.size() > INT_MAX) {
    return leveldb::Status::InvalidArgument("zk: payload too large");
  }
  return Create_(kZkRootNode + path, data.data(), data.size(), ZOO_EPHEMERAL,
                 nullptr, priority);
}

leveldb::Status ZookeeperClient::CreateNodeSyncWithStat(
    const std::string& path, const std::string& data, int32_t* out_version,
    ZkRequestPriority priority) {
  if (data.size() > INT_MAX) {
    return leveldb::Status::InvalidArgument("zk: payload too large");
  }
  int32_t ignored_version;
  return Create_(kZkRootNode + path, data.data(), data.size(), 0,
                 out_version != nullptr ? out_version : &ignored_version,
                 priority);
}

leveldb::Status ZookeeperClient::GetDataOfNodeAsync(
    const std::string& path, PendingRequest* pending,
    ZkRequestPriority priority) {
  return Submit(
      pending, kZkRootNode.size() + path.size() + 1, priority,
      [](zhandle_t* h, const Request& request, const void* arg) {
        return zoo_aget(h, request.path.c_str(), 0, Request::DataCallback, arg);
      },
      kZkRootNode + path);
}

leveldb::Status ZookeeperClient::WaitForRequest(
    const PendingRequest& pending, BlobfsDistributedFileMeta* meta) {
  pending->done.Wait();
  if (!pending->status.ok() || meta == nullptr) return pending->status;
  if (pending->null_data ||
      !meta->DecodeFrom(pending->data.data(), pending->data.size())) {
    return leveldb::Status::Corruption("blobfs file meta decode");
  }
  meta->SetZkVersion(pending->version);
  return leveldb::Status::OK();
}

leveldb::Status ZookeeperClient::GetNodeDataSync(const std::string& path,
                                                 std::string* data) {
  return GetNodeDataSyncWithStat(path, data);
}

leveldb::Status ZookeeperClient::GetNodeDataSyncWithStat(
    const std::string& path, std::string* data, int32_t* out_version,
    ZkRequestPriority priority) {
  if (data == nullptr)
    return leveldb::Status::InvalidArgument("zk: data is null");
  PendingRequest ctx;
  const auto enqueued = GetDataOfNodeAsync(path, &ctx, priority);
  if (!enqueued.ok()) return enqueued;
  const auto status = WaitForRequest(ctx);
  if (!status.ok()) return status;
  if (ctx->null_data) return leveldb::Status::Corruption("zk: null node data");
  *data = std::move(ctx->data);
  if (out_version != nullptr) *out_version = ctx->version;
  return status;
}

leveldb::Status ZookeeperClient::SyncPath(const std::string& path,
                                          ZkRequestPriority priority) {
  PendingRequest ctx;
  const auto status = Submit(
      &ctx, kZkRootNode.size() + path.size() + 1, priority,
      [](zhandle_t* h, const Request& request, const void* arg) {
        return zoo_async(h, request.path.c_str(), Request::CreateCallback, arg);
      },
      kZkRootNode + path);
  if (!status.ok()) return status;
  ctx->done.Wait();
  return ctx->status;
}

void ZookeeperClient::ChildrenWatchCallback(zhandle_t*, int, int, const char*,
                                            void* arg) {
  auto* watch = static_cast<ZkChildrenWatch*>(arg);
  if (watch == nullptr) return;
  {
    std::lock_guard<std::mutex> lock(watch->mu);
    watch->fired.store(true, std::memory_order_release);
  }
  watch->cv.notify_one();
}

leveldb::Status ZookeeperClient::GetChildren_(
    const std::string& path, std::vector<std::string>* children,
    int32_t* out_cversion, ZkChildrenWatch* watch, ZkRequestPriority priority) {
  std::shared_ptr<ChildrenRequest> ctx;
  const auto status = Submit(
      &ctx, kZkRootNode.size() + path.size() + 1, priority,
      [&](zhandle_t* h, const ChildrenRequest& request, const void* arg) {
        if (watch != nullptr) {
          return zoo_awget_children(h, request.path.c_str(),
                                    ChildrenWatchCallback, watch,
                                    ChildrenRequest::NamesCallback, arg);
        }
        if (out_cversion != nullptr) {
          return zoo_aget_children2(h, request.path.c_str(), 0,
                                    ChildrenRequest::Callback, arg);
        }
        return zoo_aget_children(h, request.path.c_str(), 0,
                                 ChildrenRequest::NamesCallback, arg);
      },
      kZkRootNode + path);
  if (!status.ok()) return status;
  ctx->done.Wait();
  if (ctx->status.ok()) {
    *children = std::move(ctx->children);
    if (out_cversion != nullptr) *out_cversion = ctx->version;
  }
  return ctx->status;
}

leveldb::Status ZookeeperClient::GetChildrenOfNodeSync(
    const std::string& path, std::vector<std::string>& children,
    ZkRequestPriority priority) {
  return GetChildren_(path, &children, nullptr, nullptr, priority);
}

leveldb::Status ZookeeperClient::GetChildrenWithStat(
    const std::string& path, std::vector<std::string>* children,
    int32_t* out_cversion, ZkRequestPriority priority) {
  int32_t ignored_cversion;
  return GetChildren_(
      path, children,
      out_cversion != nullptr ? out_cversion : &ignored_cversion, nullptr,
      priority);
}

leveldb::Status ZookeeperClient::GetChildrenWithWatch(
    const std::string& path, std::vector<std::string>* children,
    ZkChildrenWatch* watch, ZkRequestPriority priority) {
  return GetChildren_(path, children, nullptr, watch, priority);
}

leveldb::Status ZookeeperClient::Set_(const std::string& path, const char* data,
                                      size_t size, int expected_version,
                                      int32_t* out_version,
                                      ZkRequestPriority priority) {
  if (size > INT_MAX)
    return leveldb::Status::InvalidArgument("zk: payload too large");
  PendingRequest ctx;
  const auto status = Submit(
      &ctx, kZkRootNode.size() + path.size() + size + 2, priority,
      [&](zhandle_t* h, const Request& request, const void* arg) {
        return zoo_aset(h, request.path.c_str(), request.data.data(),
                        request.data.size(), expected_version,
                        Request::StatCallback, arg);
      },
      kZkRootNode + path, data, size);
  if (!status.ok()) return status;
  ctx->done.Wait();
  if (ctx->status.ok() && out_version != nullptr) *out_version = ctx->version;
  return ctx->status;
}

leveldb::Status ZookeeperClient::SetNodeDataSyncWithVersion(
    const std::string& path, const std::vector<char>& data,
    int expected_version, int32_t* out_new_version,
    ZkRequestPriority priority) {
  return Set_(path, data.data(), data.size(), expected_version, out_new_version,
              priority);
}

leveldb::Status ZookeeperClient::Delete_(const std::string& path,
                                         int expected_version,
                                         PendingRequest* pending,
                                         ZkRequestPriority priority) {
  return Submit(
      pending, kZkRootNode.size() + path.size() + 1, priority,
      [&](zhandle_t* h, const Request& request, const void* arg) {
        return zoo_adelete(h, request.path.c_str(), expected_version,
                           Request::VoidCallback, arg);
      },
      kZkRootNode + path);
}

leveldb::Status ZookeeperClient::DeleteNodeAsync(const std::string& path,
                                                 PendingRequest* pending,
                                                 ZkRequestPriority priority) {
  return Delete_(path, -1, pending, priority);
}

leveldb::Status ZookeeperClient::DeleteNodeSyncWithVersion(
    const std::string& path, int expected_version, ZkRequestPriority priority) {
  PendingRequest pending;
  const auto status = Delete_(path, expected_version, &pending, priority);
  return status.ok() ? WaitForRequest(pending) : status;
}

leveldb::Status ZookeeperClient::MultiSync(const std::vector<ZkMultiOp>& ops,
                                           std::vector<int32_t>* out_versions,
                                           ZkRequestPriority priority,
                                           leveldb::Status* first_op_status) {
  if (ops.empty()) {
    if (out_versions != nullptr) out_versions->clear();
    return leveldb::Status::OK();
  }
  constexpr size_t kOpBytes = sizeof(ZkMultiOp) + sizeof(zoo_op_t) +
                              sizeof(zoo_op_result_t) + sizeof(Stat);
  const size_t fixed_bytes = kOpBytes + kZkRootNode.size() + 2;
  const size_t limit = Connection::MaxRequestBytes(priority);
  const auto too_large = [] {
    return leveldb::Status::InvalidArgument("zk: multi exceeds byte quota");
  };
  if (ops.size() > limit / fixed_bytes) return too_large();
  size_t bytes = ops.size() * fixed_bytes;
  for (const auto& op : ops) {
    if (op.path.size() > limit - bytes) return too_large();
    bytes += op.path.size();
    if (op.data.size() > limit - bytes) return too_large();
    bytes += op.data.size();
  }

  std::shared_ptr<MultiRequest> ctx;
  const auto status = Submit(
      &ctx, bytes, priority,
      [](zhandle_t* h, MultiRequest& request, const void* arg) {
        return zoo_amulti(h, request.requests.size(), request.requests.data(),
                          request.results.data(), MultiRequest::Callback, arg);
      },
      ops);
  if (!status.ok()) return status;
  ctx->done.Wait();
  if (first_op_status)
    *first_op_status = ZkStatusFromRc(ctx->results.front().err);
  if (ctx->status.ok() && out_versions != nullptr) {
    out_versions->assign(ops.size(), -1);
    for (size_t i = 0; i < ops.size(); ++i) {
      if (ops[i].type == ZkMultiOp::kSet)
        (*out_versions)[i] = ctx->stats[i].version;
      if (ops[i].type == ZkMultiOp::kCreate) (*out_versions)[i] = 0;
    }
  }
  return ctx->status;
}

leveldb::Status ZookeeperClient::FencedMultiSyncWithVersion(
    const std::string& fence, int expected_version, std::vector<ZkMultiOp> ops,
    std::vector<int32_t>* versions) {
  ops.insert(ops.begin(), {ZkMultiOp::kCheck, fence, expected_version, {}});
  return MultiSync(ops, versions);
}

leveldb::Status ZookeeperClient::FencedMultiSync(
    const std::string& fence, std::vector<ZkMultiOp> ops,
    std::vector<int32_t>* versions) {
  if (fence.empty()) return MultiSync(ops, versions);
  ops.insert(ops.begin(), {ZkMultiOp::kCheck, fence, 0, {}});
  leveldb::Status check;
  auto status =
      MultiSync(ops, versions, ZkRequestPriority::kForeground, &check);
  if (check.IsAborted() || check.IsNotFound())
    return leveldb::Status::Aborted("compute instance fenced");
  return status;
}

leveldb::Status ZookeeperClient::ReadMainAuthority(
    leveldb::MainAuthorityRecord* record, int32_t* version) {
  std::string data;
  auto status = GetNodeDataSyncWithStat(kMainAuthorityPath, &data, version);
  return status.ok() ? leveldb::DecodeMainAuthority(data, record) : status;
}

leveldb::Status ZookeeperClient::CreateMainAuthority(
    const leveldb::MainAuthorityRecord& record) {
  auto status = leveldb::CheckMainAuthorityCas(nullptr, -1, -1, record);
  if (!status.ok()) return status;
  status = CreateParents_(kZkRootNode + kMainAuthorityPath);
  if (!status.ok()) return status;
  // A crash during bootstrap must never leave a READY epoch without its
  // issuers.
  std::string limits;
  leveldb::PutFixed64(&limits, 1);
  leveldb::PutFixed64(&limits, 1);
  status = MultiSync({{ZkMultiOp::kCreate, kMainAuthorityPath, -1,
                       leveldb::EncodeMainAuthority(record)},
                      {ZkMultiOp::kCreate, kIssuerPath, -1, limits}});
  return status.IsInvalidArgument()
             ? leveldb::Status::Aborted("authority exists")
             : status;
}

leveldb::Status ZookeeperClient::WriteMainAuthorityCas(
    const leveldb::MainAuthorityRecord& record, int32_t expected,
    int32_t* version) {
  leveldb::MainAuthorityRecord current;
  int32_t actual;
  auto status = ReadMainAuthority(&current, &actual);
  if (!status.ok()) return status;
  status = leveldb::CheckMainAuthorityCas(&current, actual, expected, record);
  if (!status.ok()) return status;
  const auto data = leveldb::EncodeMainAuthority(record);
  return Set_(kMainAuthorityPath, data.data(), data.size(), expected, version,
              ZkRequestPriority::kForeground);
}

leveldb::Status ZookeeperClient::CreateParents_(const std::string& full_path) {
  for (size_t i = 1; i < full_path.size(); ++i) {
    if (full_path[i] != '/') continue;
    const auto status = Create_(full_path.substr(0, i), nullptr, 0, 0, nullptr,
                                ZkRequestPriority::kForeground);
    if (!status.ok() && !status.IsInvalidArgument()) return status;
  }
  return leveldb::Status::OK();
}

leveldb::Status ZookeeperClient::EnsureParentPaths(
    const std::vector<std::string>& paths) {
  for (const auto& path : paths) {
    auto status = CreateParents_(path);
    if (!status.ok()) return status;
    status =
        Create_(path, nullptr, 0, 0, nullptr, ZkRequestPriority::kForeground);
    if (!status.ok() && !status.IsInvalidArgument()) return status;
  }
  return leveldb::Status::OK();
}

leveldb::Status ZookeeperClient::RegisterMemberEphemeral(
    const std::string& node_id, const std::string& payload) {
  auto status = EnsureParentPaths({kZkRootNode + kElsmMembersZkNode});
  if (!status.ok()) return status;
  return CreateEphemeralSync(kElsmMembersZkNode + "/" + node_id, payload);
}

leveldb::Status ZookeeperClient::ListMembers(
    std::vector<std::string>* node_ids) {
  return GetChildrenOfNodeSync(kElsmMembersZkNode, *node_ids);
}

}  // namespace spdk_env
