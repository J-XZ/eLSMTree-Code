#include "distributed_env_util/zk_status.h"
#include "distributed_env_util/zookeeper_client.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_server.h"
#include "distributed_env_util/distributed_env_client.h"

#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <new>
#include <string_view>
#include <thread>
#include <zookeeper/proto.h>

struct _zhandle {
  watcher_fn watcher;
  void* context;
  int timeout;
};

namespace {

thread_local size_t observed_allocation_size;
thread_local std::atomic<bool>* observed_allocation;

}  // namespace

void* operator new(size_t size) {
  if (observed_allocation != nullptr && size == observed_allocation_size) {
    observed_allocation->store(true);
  }
  if (void* ptr = std::malloc(size == 0 ? 1 : size)) return ptr;
  throw std::bad_alloc();
}

void operator delete(void* ptr) noexcept { std::free(ptr); }

void operator delete(void* ptr, size_t) noexcept { std::free(ptr); }

namespace {

using namespace std::chrono_literals;
using Reply = std::function<void(int)>;

class FakeZooKeeper {
 public:
  struct Operation {
    zhandle_t* handle = nullptr;
    std::string path;
    Reply reply;
  };

  FakeZooKeeper() { active = this; }
  ~FakeZooKeeper() { active = nullptr; }

  zhandle_t* Init(watcher_fn watcher, void* arg, int timeout) {
    zhandle_t* handle;
    bool first;
    {
      std::lock_guard lock(mu_);
      first = handles_.empty();
      handles_.push_back(std::make_unique<zhandle_t>(
          zhandle_t{watcher, arg,
                    timeout + 1000 * static_cast<int>(handles_.size() + 1)}));
      handle = handles_.back().get();
    }
    if (first) Fire(handle, ZOO_CONNECTED_STATE);
    cv_.notify_all();
    return handle;
  }

  void Close(zhandle_t* handle) {
    Fire(handle, ZOO_CONNECTED_STATE);
    std::deque<Operation> drained;
    {
      std::lock_guard lock(mu_);
      for (auto it = pending_.begin(); it != pending_.end();) {
        if (it->handle == handle) {
          drained.push_back(std::move(*it));
          it = pending_.erase(it);
        } else {
          ++it;
        }
      }
    }
    for (auto& op : drained) op.reply(op.path == "/a/old" ? ZOK : ZCLOSING);
  }

  static void Fire(zhandle_t* handle, int state) {
    handle->watcher(handle, ZOO_SESSION_EVENT, state, nullptr, handle->context);
  }

  zhandle_t* Handle(size_t index) {
    std::unique_lock lock(mu_);
    if (!cv_.wait_for(lock, 2s, [&] { return handles_.size() > index; })) {
      ADD_FAILURE() << "ZooKeeper handle was not opened";
      return nullptr;
    }
    return handles_[index].get();
  }

  int Submit(zhandle_t* handle, const char* path, Reply reply) {
    const auto key = std::string_view(path);
    if (key == "/a/invalid") return ZINVALIDSTATE;
    if (key == "/a/unserialized") return ZMARSHALLINGERROR;
    const bool uncertain = key == "/a/queued-with-error";
    {
      std::lock_guard lock(mu_);
      pending_.push_back({handle, path, std::move(reply)});
    }
    cv_.notify_all();
    return uncertain ? ZMARSHALLINGERROR : ZOK;
  }

  Operation Take(const std::string& path) {
    std::unique_lock lock(mu_);
    auto find = [&] {
      return std::find_if(pending_.begin(), pending_.end(),
                          [&](const auto& op) { return op.path == path; });
    };
    if (!cv_.wait_for(lock, 2s, [&] { return find() != pending_.end(); })) {
      ADD_FAILURE() << "ZooKeeper operation was not submitted for " << path;
      return {};
    }
    auto it = find();
    Operation result = std::move(*it);
    pending_.erase(it);
    return result;
  }

  static FakeZooKeeper* active;

 private:
  std::mutex mu_;
  std::condition_variable cv_;
  std::vector<std::unique_ptr<zhandle_t>> handles_;
  std::deque<Operation> pending_;
};

FakeZooKeeper* FakeZooKeeper::active = nullptr;
constexpr int kReadVersion = 23;
constexpr int kSetVersion = 87;
constexpr int kCreateVersion = 17;
constexpr int kChildrenVersion = 61;

}  // namespace

extern "C" {

zhandle_t* zookeeper_init(const char*, watcher_fn watcher, int timeout,
                          const clientid_t*, void* arg, int) {
  return FakeZooKeeper::active->Init(watcher, arg, timeout);
}

int zookeeper_close(zhandle_t* handle) {
  FakeZooKeeper::active->Close(handle);
  return ZOK;
}

int zoo_recv_timeout(zhandle_t* handle) { return handle->timeout; }

int zoo_aget(zhandle_t* handle, const char* path, int, data_completion_t done,
             const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    if (rc != ZOK) {
      done(rc, nullptr, 0, nullptr, arg);
      return;
    }
    Stat stat{};
    stat.version = kReadVersion;
    const auto key = std::string_view(path);
    if (key == "/a/oversized") {
      done(ZOK, "x", 1024 * 1024 + 1, &stat, arg);
    } else if (key == "/a/null") {
      done(ZOK, nullptr, -1, &stat, arg);
    } else if (key == "/a/meta") {
      spdk_env::BlobfsDistributedFileMeta meta;
      meta.SetFileSize(4096);
      meta.SetClusterList({47});
      meta.SetStorageNodeName("storage");
      const auto data = meta.EncodeMeta();
      done(ZOK, data.data(), data.size(), &stat, arg);
    } else {
      const std::string data(4096, 'z');
      done(ZOK, data.data(), data.size(), &stat, arg);
    }
  });
}

int zoo_adelete(zhandle_t* handle, const char* path, int version,
                void_completion_t done, const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    if (std::string_view(path) == "/a/versioned-delete") EXPECT_EQ(version, 12);
    done(rc, arg);
  });
}

int zoo_acreate(zhandle_t* handle, const char* path, const char* value, int len,
                const ACL_vector*, int flags, string_completion_t done,
                const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    if (std::string_view(path) == "/a/ephemeral") {
      EXPECT_EQ(flags, ZOO_EPHEMERAL);
      EXPECT_EQ(std::string_view(value, len), "member");
    }
    done(rc, nullptr, arg);
  });
}

int zoo_acreate2(zhandle_t* handle, const char* path, const char*, int,
                 const ACL_vector*, int, string_stat_completion_t done,
                 const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    Stat stat{};
    stat.version = kCreateVersion;
    done(rc, path, &stat, arg);
  });
}

int zoo_aset(zhandle_t* handle, const char* path, const char* data, int len,
             int version, stat_completion_t done, const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    EXPECT_EQ(std::string_view(data, len), "v");
    EXPECT_EQ(version, 3);
    Stat stat{};
    stat.version = kSetVersion;
    done(rc, &stat, arg);
  });
}

int zoo_aget_children2(zhandle_t* handle, const char* path, int,
                       strings_stat_completion_t done, const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    char first[] = "first";
    char second[] = "second";
    char* values[] = {first, second};
    String_vector names{2, values};
    Stat stat{};
    stat.cversion = kChildrenVersion;
    done(rc, &names, &stat, arg);
  });
}

int zoo_awget_children(zhandle_t* handle, const char* path, watcher_fn watcher,
                       void* watch, strings_completion_t done,
                       const void* arg) {
  return FakeZooKeeper::active->Submit(handle, path, [=](int rc) {
    String_vector names{};
    if (rc == ZOK)
      watcher(handle, ZOO_CHILD_EVENT, ZOO_CONNECTED_STATE, nullptr, watch);
    done(rc, &names, arg);
  });
}

int zoo_amulti(zhandle_t* handle, int count, const zoo_op_t* ops,
               zoo_op_result_t* results, void_completion_t done,
               const void* arg) {
  if (count == 1) {
    EXPECT_EQ(ops[0].type, ZOO_CREATE_OP);
    return FakeZooKeeper::active->Submit(
        handle, ops[0].create_op.path, [=](int rc) {
          EXPECT_GT(ops[0].create_op.datalen, 0);
          EXPECT_EQ(ops[0].create_op.data[0], 'm');
          done(rc, arg);
        });
  }
  return FakeZooKeeper::active->Submit(handle, "/multi", [=](int rc) {
    if (count == 3) {
      EXPECT_EQ(ops[0].type, ZOO_CHECK_OP);
      EXPECT_EQ(ops[0].check_op.version, 9);
      EXPECT_EQ(std::string(ops[0].check_op.path),
                spdk_env::kZkRootNode + spdk_env::BlobfsPoolReadyZkPath(0, 0));
      for (int i = 1; i < count; ++i) {
        EXPECT_EQ(ops[i].type, ZOO_CREATE_OP);
        EXPECT_EQ(std::string(ops[i].create_op.path),
                  spdk_env::kZkRootNode +
                      spdk_env::BlobfsFileZkPath(
                          0, i == 1 ? "001101.ldb" : "001102.ldb", 1));
        spdk_env::BlobfsDistributedFileMeta meta;
        EXPECT_TRUE(
            meta.DecodeFrom(ops[i].create_op.data, ops[i].create_op.datalen));
        EXPECT_EQ(meta.GetCurrentUsedSize(), 1024u);
      }
      done(rc, arg);
      return;
    }
    EXPECT_EQ(count, 4);
    if (count == 4) {
      EXPECT_EQ(ops[0].type, ZOO_CHECK_OP);
      EXPECT_STREQ(ops[0].check_op.path, "/a/check");
      EXPECT_EQ(ops[0].check_op.version, 8);
      EXPECT_EQ(ops[1].type, ZOO_CREATE_OP);
      EXPECT_STREQ(ops[1].create_op.path, "/a/create");
      EXPECT_EQ(ops[1].create_op.flags, 0);
      EXPECT_EQ(ops[2].type, ZOO_SETDATA_OP);
      EXPECT_STREQ(ops[2].set_op.path, "/a/set");
      EXPECT_EQ(ops[2].set_op.version, 3);
      EXPECT_EQ(std::string_view(ops[2].set_op.data, ops[2].set_op.datalen),
                "set");
      EXPECT_NE(ops[2].set_op.stat, nullptr);
      results[2].stat = ops[2].set_op.stat;
      if (results[2].stat != nullptr) results[2].stat->version = kSetVersion;
      EXPECT_EQ(ops[3].type, ZOO_DELETE_OP);
      EXPECT_STREQ(ops[3].delete_op.path, "/a/delete");
      results[0].err = rc;
    }
    done(rc, arg);
  });
}

}  // extern "C"

namespace spdk_env {

using leveldb::Status;

TEST(ZookeeperSessionTest, RcMatrixMapsToDistinctStatus) {
  EXPECT_TRUE(ZkStatusFromRc(ZOK).ok());

  Status nf = ZkStatusFromRc(ZNONODE);
  EXPECT_TRUE(nf.IsNotFound());
  EXPECT_FALSE(nf.ok());

  Status iae = ZkStatusFromRc(ZNODEEXISTS);
  EXPECT_TRUE(iae.IsInvalidArgument());
  EXPECT_FALSE(iae.ok());

  Status cor = ZkStatusFromRc(ZBADVERSION);
  EXPECT_TRUE(cor.IsAborted());

  Status ioe = ZkStatusFromRc(ZCONNECTIONLOSS);
  EXPECT_TRUE(ioe.IsIOError());
  EXPECT_TRUE(ZkStatusFromRc(ZOPERATIONTIMEOUT).IsIOError());
  EXPECT_TRUE(ZkStatusFromRc(ZSESSIONEXPIRED).IsIOError());
  EXPECT_TRUE(ZkStatusFromRc(ZINVALIDSTATE).IsIOError());
}

TEST(ZookeeperSessionTest, SessionStateMapping) {
  EXPECT_EQ(ZkSessionStateFromZooState(ZOO_CONNECTED_STATE),
            ZkSessionState::kConnected);
  EXPECT_EQ(ZkSessionStateFromZooState(ZOO_EXPIRED_SESSION_STATE),
            ZkSessionState::kExpired);
  EXPECT_EQ(ZkSessionStateFromZooState(ZOO_AUTH_FAILED_STATE),
            ZkSessionState::kExpired);
  EXPECT_EQ(ZkSessionStateFromZooState(ZOO_CONNECTING_STATE),
            ZkSessionState::kSuspended);
  EXPECT_EQ(ZkSessionStateFromZooState(ZOO_ASSOCIATING_STATE),
            ZkSessionState::kSuspended);
}

TEST(ZookeeperSessionTest, TimeoutConstantsAreWithinServerBounds) {
  EXPECT_GT(ZookeeperClient::kZkRequestedTimeoutMs, 0);
  EXPECT_LE(ZookeeperClient::kZkRequestedTimeoutMs, 40000);
  EXPECT_LT(ZookeeperClient::kZkSuspendedWaitMs,
            ZookeeperClient::kZkRequestedTimeoutMs);
}

TEST(ZookeeperSessionTest, ChildrenWatchCallbackOnlyFiresAndNotifies) {
  ZkChildrenWatch watch;
  bool waiter_saw_fire = false;
  std::thread waiter([&] {
    std::unique_lock<std::mutex> lock(watch.mu);
    EXPECT_TRUE(watch.cv.wait_for(lock, std::chrono::seconds(2), [&] {
      return watch.fired.load(std::memory_order_acquire);
    }));
    waiter_saw_fire = watch.fired.load(std::memory_order_acquire);
  });
  ZookeeperClient::ChildrenWatchCallback(nullptr, ZOO_CHILD_EVENT,
                                         ZOO_CONNECTED_STATE, nullptr, &watch);
  waiter.join();
  EXPECT_TRUE(waiter_saw_fire);
}

TEST(ZookeeperSessionTest,
     SyncRequestsSubmitWhileAnotherWaitsAndUseReturnedStats) {
  FakeZooKeeper zk;
  std::string payload = "original";
  int32_t version = -1;
  ZookeeperClient client("unused", 30000);
  auto read = std::async(std::launch::async, [&] {
    return client.GetNodeDataSyncWithStat("/slow", &payload, &version);
  });
  auto slow = zk.Take("/a/slow");
  ASSERT_TRUE(slow.reply);

  auto ephemeral = std::async(std::launch::async, [&] {
    return client.CreateEphemeralSync("/ephemeral", "member");
  });
  auto create = zk.Take("/a/ephemeral");
  if (create.reply) create.reply(ZOK);
  EXPECT_EQ(read.wait_for(0ms), std::future_status::timeout);
  slow.reply(ZOK);
  EXPECT_TRUE(ephemeral.get().ok());
  EXPECT_TRUE(read.get().ok());
  EXPECT_EQ(payload, std::string(4096, 'z'));
  EXPECT_EQ(version, kReadVersion);

  auto check = [&](const std::string& path, auto call, int rc = ZOK) {
    auto result = std::async(std::launch::async, call);
    auto op = zk.Take("/a" + path);
    if (op.reply) op.reply(rc);
    return result.get();
  };
  EXPECT_TRUE(check("/create", [&] {
                return client.CreateNodeSyncWithStat("/create", "data",
                                                     &version);
              }).ok());
  EXPECT_EQ(version, kCreateVersion);
  EXPECT_TRUE(check("/set", [&] {
                return client.SetNodeDataSyncWithVersion("/set", {'v'}, 3,
                                                         &version);
              }).ok());
  EXPECT_EQ(version, kSetVersion);
  EXPECT_TRUE(check(
                  "/versioned-delete",
                  [&] {
                    return client.DeleteNodeSyncWithVersion("/versioned-delete",
                                                            12);
                  },
                  ZBADVERSION)
                  .IsAborted());

  std::vector<std::string> children;
  EXPECT_TRUE(check("/children", [&] {
                return client.GetChildrenWithStat("/children", &children,
                                                  &version);
              }).ok());
  EXPECT_THAT(children, testing::ElementsAre("first", "second"));
  EXPECT_EQ(version, kChildrenVersion);

  payload = "unchanged";
  EXPECT_TRUE(check("/oversized", [&] {
                return client.GetNodeDataSyncWithStat("/oversized", &payload,
                                                      &version);
              }).IsCorruption());
  EXPECT_EQ(version, kChildrenVersion);
  EXPECT_EQ(payload, "unchanged");
  EXPECT_TRUE(check("/null", [&] {
                return client.GetNodeDataSync("/null", &payload);
              }).IsCorruption());
  EXPECT_EQ(payload, "unchanged");
}

TEST(ZookeeperSessionTest, OwnedFileReadPreservesStorageAndVersion) {
  FakeZooKeeper zk;
  ZookeeperClient client("unused", 30000);
  ZookeeperClient::PendingRequest pending;
  ASSERT_TRUE(client.GetDataOfNodeAsync("/meta", &pending).ok());
  auto result = zk.Take("/a/meta");
  ASSERT_TRUE(result.reply);
  result.reply(ZOK);
  BlobfsDistributedFileMeta meta;
  ASSERT_TRUE(ZookeeperClient::WaitForRequest(pending, &meta).ok());
  EXPECT_EQ(meta.GetStorageNodeName(), "storage");
  EXPECT_EQ(meta.GetZkVersion(), kReadVersion);
}

struct ZookeeperClientTestPeer {
  static long ConnectionReferences(const ZookeeperClient& client) {
    return client.connection_.use_count();
  }
};

constexpr size_t kSharedSlots = ZookeeperClient::kMaxInflightOps -
                                ZookeeperClient::kStagingReservedSlots -
                                ZookeeperClient::kSealReservedSlots;

TEST(ZookeeperSessionTest,
     QuotaReservesForegroundAndKeepsAbandonedRequestsUntilCompletion) {
  FakeZooKeeper zk;
  auto client = std::make_unique<ZookeeperClient>("unused", 30000);
  constexpr auto background = ZkRequestPriority::kBackground;
  constexpr size_t reserved = ZookeeperClient::kForegroundReservedSlots;
  constexpr size_t limit = ZookeeperClient::kMaxInflightOps;
  ZookeeperClient::PendingRequest pending;
  EXPECT_TRUE(
      client->GetDataOfNodeAsync("/invalid", &pending, background).IsIOError());
  EXPECT_FALSE(pending);
  for (size_t i = 0; i < limit - reserved; ++i) {
    ASSERT_TRUE(client
                    ->GetDataOfNodeAsync("/bg" + std::to_string(i), &pending,
                                         background)
                    .ok());
    pending.reset();
  }
  auto background_waiter = std::async(std::launch::async, [ptr = client.get()] {
    ZookeeperClient::PendingRequest next;
    return ptr->DeleteNodeAsync("/queued-bg", &next, background);
  });
  EXPECT_EQ(background_waiter.wait_for(30ms), std::future_status::timeout);

  for (size_t i = 0; i < reserved - ZookeeperClient::kSealReservedSlots; ++i) {
    ASSERT_TRUE(
        client->DeleteNodeAsync("/fg" + std::to_string(i), &pending).ok());
    pending.reset();
  }
  auto foreground_waiter = std::async(std::launch::async, [ptr = client.get()] {
    ZookeeperClient::PendingRequest next;
    return ptr->DeleteNodeAsync("/queued-fg", &next);
  });
  EXPECT_EQ(foreground_waiter.wait_for(30ms), std::future_status::timeout);
  auto done = zk.Take("/a/fg0");
  if (done.reply) done.reply(ZOK);
  EXPECT_EQ(foreground_waiter.wait_for(2s), std::future_status::ready);
  EXPECT_TRUE(foreground_waiter.get().ok());
  EXPECT_EQ(background_waiter.wait_for(30ms), std::future_status::timeout);
  done = zk.Take("/a/bg0");
  if (done.reply) done.reply(ZOK);
  EXPECT_EQ(background_waiter.wait_for(2s), std::future_status::ready);
  EXPECT_TRUE(background_waiter.get().ok());

  const long refs = ZookeeperClientTestPeer::ConnectionReferences(*client);
  auto stopped = std::async(std::launch::async, [ptr = client.get()] {
    ZookeeperClient::PendingRequest next;
    return ptr->DeleteNodeAsync("/stop", &next, background);
  });
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (ZookeeperClientTestPeer::ConnectionReferences(*client) == refs &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  if (ZookeeperClientTestPeer::ConnectionReferences(*client) <= refs) {
    ADD_FAILURE() << "quota waiter did not acquire the connection state";
    done = zk.Take("/a/bg1");
    if (done.reply) done.reply(ZOK);
    stopped.wait();
    return;
  }
  client.reset();
  EXPECT_EQ(stopped.wait_for(2s), std::future_status::ready);
  EXPECT_TRUE(stopped.get().IsIOError());
}

TEST(ZookeeperSessionTest, SyncOperationsUseTheirExplicitPriority) {
  constexpr auto fg = ZkRequestPriority::kForeground;
  constexpr auto bg = ZkRequestPriority::kBackground;
  constexpr auto seal = ZkRequestPriority::kCommitCritical;
  constexpr size_t max_bg = ZookeeperClient::kMaxInflightOps -
                            ZookeeperClient::kForegroundReservedSlots;
  for (const auto priority : {fg, bg, seal}) {
    FakeZooKeeper zk;
    auto client = std::make_unique<ZookeeperClient>("unused", 30000);
    ZookeeperClient::PendingRequest pending;
    const size_t fg_slots = priority == fg ? 0 : kSharedSlots;
    const size_t bg_slots = priority == fg ? max_bg : priority == seal ? 1 : 0;
    const size_t seal_slots =
        priority == seal ? 0 : ZookeeperClient::kSealReservedSlots;
    for (size_t i = 0; i < fg_slots; ++i) {
      ASSERT_TRUE(client->DeleteNodeAsync("/hold-fg", &pending, fg).ok());
    }
    for (size_t i = 0; i < bg_slots; ++i) {
      ASSERT_TRUE(client->DeleteNodeAsync("/hold-bg", &pending, bg).ok());
    }
    for (size_t i = 0; i < seal_slots; ++i) {
      ASSERT_TRUE(client->DeleteNodeAsync("/hold-seal", &pending, seal).ok());
    }
    const auto run = [&](const char* path, auto call) {
      auto result = std::async(std::launch::async, call);
      auto request = zk.Take(path);
      if (!request.reply) {
        client.reset();
        return result.get();
      }
      request.reply(ZOK);
      return result.get();
    };
    ASSERT_TRUE(run("/a/multi-priority", [&] {
                  return client->MultiSync(
                      {{ZkMultiOp::kCreate, "/multi-priority", -1, "meta"}},
                      nullptr, priority);
                }).ok());
    ASSERT_TRUE(run("/a/set", [&] {
                  return client->SetNodeDataSyncWithVersion("/set", {'v'}, 3,
                                                            nullptr, priority);
                }).ok());
    ASSERT_TRUE(run("/a/versioned-delete", [&] {
                  return client->DeleteNodeSyncWithVersion("/versioned-delete",
                                                           12, priority);
                }).ok());
    std::vector<std::string> children;
    ASSERT_TRUE(run("/a/children", [&] {
                  return client->GetChildrenWithStat("/children", &children,
                                                     nullptr, priority);
                }).ok());
    EXPECT_THAT(children, testing::ElementsAre("first", "second"));
    ZkChildrenWatch watch;
    ASSERT_TRUE(run("/a/watched", [&] {
                  return client->GetChildrenWithWatch("/watched", &children,
                                                      &watch, priority);
                }).ok());
    EXPECT_TRUE(watch.fired.load());
    ASSERT_TRUE(run("/a/create", [&] {
                  return client->CreateNodeSync("/create", "data", 4, priority);
                }).ok());
  }
}

TEST(ZookeeperSessionTest, MultiWaitsForBytesBeforeCopyAndReleasesThemOnError) {
  constexpr auto seal = ZkRequestPriority::kCommitCritical;
  constexpr size_t payload_size = ZookeeperClient::kSealReservedBytes * 3 / 4;
  FakeZooKeeper zk;
  auto client = std::make_unique<ZookeeperClient>("unused", 30000);
  const std::vector<ZkMultiOp> held_ops{
      {ZkMultiOp::kCreate, "/held", -1, std::string(payload_size, 'm')}};
  const std::vector<ZkMultiOp> waiting_ops{
      {ZkMultiOp::kCreate, "/waiting", -1, std::string(payload_size, 'm')}};
  const std::vector<ZkMultiOp> rejected_ops{
      {ZkMultiOp::kCreate, "/invalid", -1, std::string(payload_size, 'm')}};
  std::atomic<bool> copied{false};
  const auto submit = [&](const auto& ops) {
    return client->MultiSync(ops, nullptr, seal);
  };
  const auto wait_to_copy = [&] {
    observed_allocation_size = payload_size + 1;
    observed_allocation = &copied;
    auto status = submit(waiting_ops);
    observed_allocation = nullptr;
    return status;
  };

  auto held = std::async(std::launch::async, [&] { return submit(held_ops); });
  auto request = zk.Take("/a/held");
  if (!request.reply) client.reset();
  ASSERT_TRUE(request.reply);
  auto waiting = std::async(std::launch::async, wait_to_copy);
  EXPECT_EQ(waiting.wait_for(30ms), std::future_status::timeout);
  EXPECT_FALSE(copied.load());
  request.reply(ZOK);
  EXPECT_TRUE(held.get().ok());
  request = zk.Take("/a/waiting");
  EXPECT_TRUE(copied.load());
  if (request.reply)
    request.reply(ZBADVERSION);
  else
    client.reset();
  ASSERT_TRUE(waiting.get().IsAborted());

  auto rejected =
      std::async(std::launch::async, [&] { return submit(rejected_ops); });
  if (rejected.wait_for(2s) != std::future_status::ready) {
    client.reset();
    FAIL() << "byte quota was not released after completion error";
  }
  EXPECT_TRUE(rejected.get().IsIOError());
  const std::vector<ZkMultiOp> oversized_ops{
      {ZkMultiOp::kCreate, "/oversized", -1,
       std::string(ZookeeperClient::kSealReservedBytes, 'm')}};
  EXPECT_TRUE(submit(oversized_ops).IsInvalidArgument());

  held = std::async(std::launch::async, [&] { return submit(held_ops); });
  auto request_after_error = zk.Take("/a/held");
  if (!request_after_error.reply) client.reset();
  ASSERT_TRUE(request_after_error.reply);
  copied.store(false);
  const auto refs = ZookeeperClientTestPeer::ConnectionReferences(*client);
  waiting = std::async(std::launch::async, wait_to_copy);
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (ZookeeperClientTestPeer::ConnectionReferences(*client) == refs &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  if (ZookeeperClientTestPeer::ConnectionReferences(*client) <= refs) {
    request_after_error.reply(ZOK);
    auto pending = zk.Take("/a/waiting");
    if (pending.reply)
      pending.reply(ZOK);
    else
      client.reset();
    FAIL() << "byte quota waiter did not acquire the connection state";
  }
  client.reset();
  request_after_error.reply(ZCLOSING);
  EXPECT_TRUE(held.get().IsIOError());
  EXPECT_TRUE(waiting.get().IsIOError());
  EXPECT_FALSE(copied.load());
}

TEST(ZookeeperSessionTest, StagingProgressesWhileForegroundRemainsSaturated) {
  constexpr auto bg = ZkRequestPriority::kBackground;
  FakeZooKeeper zk;
  auto client = std::make_unique<ZookeeperClient>("unused", 30000);
  for (size_t i = 0; i < kSharedSlots; ++i) {
    ZookeeperClient::PendingRequest pending;
    ASSERT_TRUE(
        client->DeleteNodeAsync("/fg" + std::to_string(i), &pending).ok());
  }
  const std::vector<ZkMultiOp> staged{
      {ZkMultiOp::kCreate, "/stage", -1, std::string(256 * 1024, 'm')}};
  for (int cycle = 0; cycle < 3; ++cycle) {
    auto foreground = std::async(std::launch::async, [&] {
      ZookeeperClient::PendingRequest pending;
      return client->DeleteNodeAsync("/replacement", &pending);
    });
    EXPECT_EQ(foreground.wait_for(30ms), std::future_status::timeout);
    auto background = std::async(std::launch::async, [&] {
      return client->MultiSync(staged, nullptr, bg);
    });
    auto stage = zk.Take("/a/stage");
    if (!stage.reply) client.reset();
    ASSERT_TRUE(stage.reply);
    stage.reply(ZOK);
    EXPECT_TRUE(background.get().ok());
    EXPECT_EQ(foreground.wait_for(0ms), std::future_status::timeout);
    auto previous = zk.Take("/a/fg" + std::to_string(cycle));
    if (!previous.reply) client.reset();
    ASSERT_TRUE(previous.reply);
    previous.reply(ZOK);
    EXPECT_TRUE(foreground.get().ok());
  }
}

TEST(ZookeeperSessionTest,
     RetiredHandleCannotPublishSessionOrCompleteAsCurrent) {
  FakeZooKeeper zk;
  ZookeeperClient::PendingRequest abandoned, draining;
  auto client = std::make_unique<ZookeeperClient>("unused", 30000);
  auto* original = zk.Handle(0);
  ASSERT_NE(original, nullptr);
  ASSERT_EQ(client->SessionEpoch(), 1u);
  ASSERT_EQ(client->NegotiatedTimeoutMs(), 31000);

  ASSERT_TRUE(client->GetDataOfNodeAsync("/old", &abandoned).ok());
  EXPECT_TRUE(
      client->GetDataOfNodeAsync("/unserialized", &draining).IsIOError());
  EXPECT_FALSE(draining);
  auto* fresh = zk.Handle(1);
  ASSERT_NE(fresh, nullptr);
  EXPECT_EQ(client->SessionState(), ZkSessionState::kSuspended);
  EXPECT_EQ(client->SessionEpoch(), 1u);
  fresh->watcher(original, ZOO_SESSION_EVENT, ZOO_CONNECTED_STATE, nullptr,
                 fresh->context);
  EXPECT_EQ(client->SessionEpoch(), 1u);
  FakeZooKeeper::Fire(fresh, ZOO_CONNECTED_STATE);
  ASSERT_TRUE(client->DeleteNodeAsync("/draining", &draining).ok());
  EXPECT_EQ(client->SessionEpoch(), 2u);
  EXPECT_EQ(client->NegotiatedTimeoutMs(), 32000);
  EXPECT_TRUE(ZookeeperClient::WaitForRequest(abandoned).IsIOError());

  client.reset();
  EXPECT_TRUE(ZookeeperClient::WaitForRequest(draining).IsIOError());
}

TEST(ZookeeperSessionTest, ExpiredSessionRejectsOperationsAndLateConnect) {
  FakeZooKeeper zk;
  ZookeeperClient client("unused", 30000);
  auto* handle = zk.Handle(0);
  ASSERT_NE(handle, nullptr);
  ZookeeperClient::PendingRequest pending, rejected;
  ASSERT_TRUE(client.GetDataOfNodeAsync("/pending", &pending).ok());
  auto op = zk.Take("/a/pending");
  ASSERT_TRUE(op.reply);

  FakeZooKeeper::Fire(handle, ZOO_CONNECTING_STATE);
  EXPECT_EQ(client.SessionState(), ZkSessionState::kSuspended);
  EXPECT_TRUE(client.GetDataOfNodeAsync("/rejected", &rejected).IsIOError());

  FakeZooKeeper::Fire(handle, ZOO_EXPIRED_SESSION_STATE);
  FakeZooKeeper::Fire(handle, ZOO_CONNECTED_STATE);
  EXPECT_EQ(client.SessionState(), ZkSessionState::kExpired);
  EXPECT_EQ(client.SessionEpoch(), 1u);
  EXPECT_TRUE(client.GetDataOfNodeAsync("/rejected", &rejected).IsIOError());
  EXPECT_FALSE(rejected);
  op.reply(ZOK);
  EXPECT_TRUE(ZookeeperClient::WaitForRequest(pending).IsIOError());
}

TEST(ZookeeperSessionTest, MarshallingErrorDrainsOrReclaimsCallbackContext) {
  FakeZooKeeper zk;
  ZookeeperClient client("unused", 30000);
  ZookeeperClient::PendingRequest pending;
  EXPECT_TRUE(
      client.GetDataOfNodeAsync("/queued-with-error", &pending).IsIOError());
  EXPECT_FALSE(pending);
  auto* second = zk.Handle(1);
  ASSERT_NE(second, nullptr);
  FakeZooKeeper::Fire(second, ZOO_CONNECTED_STATE);

  EXPECT_TRUE(client.GetDataOfNodeAsync("/unserialized", &pending).IsIOError());
  EXPECT_FALSE(pending);
  auto* third = zk.Handle(2);
  ASSERT_NE(third, nullptr);
  FakeZooKeeper::Fire(third, ZOO_CONNECTED_STATE);
  ASSERT_TRUE(client.DeleteNodeAsync("/after-reconnect", &pending).ok());
  auto op = zk.Take("/a/after-reconnect");
  ASSERT_TRUE(op.reply);
  EXPECT_EQ(op.handle, third);
  op.reply(ZOK);
  EXPECT_TRUE(ZookeeperClient::WaitForRequest(pending).ok());
}

TEST(ZookeeperSessionTest, MultiBindsSetStatAndOnlyPublishesVersionsOnSuccess) {
  FakeZooKeeper zk;
  ZookeeperClient client("unused", 30000);
  const std::vector<ZkMultiOp> ops{
      {ZkMultiOp::kCheck, "/check", 8, {}},
      {ZkMultiOp::kCreate, "/create", -1, "new"},
      {ZkMultiOp::kSet, "/set", 3, "set"},
      {ZkMultiOp::kDelete, "/delete", 4, {}},
  };
  std::vector<int32_t> versions{99};
  auto run = [&](int rc) {
    auto result = std::async(std::launch::async,
                             [&] { return client.MultiSync(ops, &versions); });
    auto op = zk.Take("/multi");
    if (op.reply) op.reply(rc);
    return result.get();
  };
  EXPECT_TRUE(run(ZBADVERSION).IsAborted());
  EXPECT_THAT(versions, testing::ElementsAre(99));
  EXPECT_TRUE(run(ZOK).ok());
  EXPECT_THAT(versions, testing::ElementsAre(-1, 0, kSetVersion, -1));
  EXPECT_TRUE(client.MultiSync({}, &versions).ok());
  EXPECT_TRUE(versions.empty());
}

TEST(ZookeeperSessionTest, DeferredBatchChecksPoolOnceAndOnlyCreatesFiles) {
  FakeZooKeeper zk;
  ZookeeperClient client("unused", 30000);
  auto make_meta = [](const std::string& name) {
    BlobfsDistributedFileMeta meta;
    meta.SetWhichCopy(0);
    meta.SetPoolReadyVersion(9);
    meta.SetFileName(name);
    meta.SetStorageNodeName("Node4n1");
    meta.SetFileSize(4096);
    meta.SetCurrentUsedSize(1024);
    meta.SetClusterList({11});
    return meta;
  };
  auto a = make_meta("001101.ldb");
  auto b = make_meta("001102.ldb");
  auto publish = [&](int rc) {
    auto result = std::async(std::launch::async, [&] {
      return DistributedEnvClient::PublishFileMetasMulti(&client, 1, {&a, &b},
                                                         {});
    });
    auto op = zk.Take("/multi");
    if (op.reply) op.reply(rc);
    return result.get();
  };

  EXPECT_TRUE(publish(ZBADVERSION).IsAborted());
  EXPECT_EQ(a.GetZkVersion(), -1);
  EXPECT_EQ(b.GetZkVersion(), -1);
  EXPECT_TRUE(publish(ZNODEEXISTS).IsInvalidArgument());
  EXPECT_EQ(a.GetZkVersion(), -1);
  EXPECT_EQ(b.GetZkVersion(), -1);
  EXPECT_TRUE(publish(ZOK).ok());
  EXPECT_EQ(a.GetZkVersion(), 0);
  EXPECT_EQ(b.GetZkVersion(), 0);
  EXPECT_FALSE(a.IsDirty());
  EXPECT_FALSE(b.IsDirty());
}

struct BlobfsScanTestPeer {
  using ScanBudget = BlobfsFileEnvServer::ScanBudget;
  static constexpr size_t kBatches =
      BlobfsFileEnvServer::kConcurrentScanBatches;
  static constexpr size_t kBatchSize = BlobfsFileEnvServer::kZkScanBatch;
};

TEST(ZookeeperSessionTest, ProxySharesBatchBudget) {
  using Peer = BlobfsScanTestPeer;
  EXPECT_EQ(Peer::kBatches * Peer::kBatchSize,
            ZookeeperClient::kMaxInflightOps -
                ZookeeperClient::kForegroundReservedSlots);
  Peer::ScanBudget budget;
  std::vector<std::unique_lock<Peer::ScanBudget>> copies;
  for (size_t i = 0; i < Peer::kBatches; ++i) copies.emplace_back(budget);
  auto another =
      std::async(std::launch::async, [&] { std::lock_guard permit(budget); });
  EXPECT_EQ(another.wait_for(30ms), std::future_status::timeout);
  copies.pop_back();
  EXPECT_EQ(another.wait_for(2s), std::future_status::ready);
}

}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
