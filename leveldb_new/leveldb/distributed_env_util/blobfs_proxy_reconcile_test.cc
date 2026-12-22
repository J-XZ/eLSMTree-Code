#include "distributed_env_util/blobfs_proxy_reconcile.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_server.h"

#include "gtest/gtest.h"

#include <atomic>
#include <chrono>
#include <future>
#include <set>
#include <thread>
#include <utility>
#include <vector>

namespace spdk_env {

TEST(BlobfsProxyReconcile, BlobfsMetaPortMapping) {
  EXPECT_EQ("4421", BlobfsMetaNvmfTrsvcid("4420"));
  EXPECT_EQ("4421", BlobfsMetaNvmfTrsvcid("4421"));
  EXPECT_EQ("4430", BlobfsMetaNvmfTrsvcid("4430"));
}

struct BlobfsFileRpcTestPeer {
  using Action = BlobfsFileEnvServer::ExistingCreate;
  using Files = BlobfsFileEnvServer::PartitionFiles;
  static constexpr auto CheckCreate = BlobfsFileEnvServer::CheckExistingCreate_;
  using Keys = BlobfsFileEnvServer::FileKeys;
  using SlotGate = BlobfsFileEnvServer::SlotGate;
  using FileOpMutex = BlobfsFileEnvServer::FileOpMutex;
  using DeleteTarget = BlobfsFileEnvServer::DeleteTarget;
  using DeleteBatchItem = BlobfsFileEnvServer::DeleteBatchItem;

  template <class Read, class DeleteZk, class Resolve>
  static leveldb::Status DeletePublished(int32_t expected_version,
                                         DeleteTarget* target, Read read,
                                         DeleteZk delete_zk, Resolve resolve) {
    return BlobfsFileEnvServer::DeletePublishedFile_(expected_version, target,
                                                     read, delete_zk, resolve);
  }

  template <class Multi, class Enqueue, class Wait, class Resolve,
            class Prepare>
  static leveldb::Status DeleteBatch(const DeleteFilesBatchPbArg& request,
                                     std::vector<DeleteBatchItem>& items,
                                     const std::vector<ZkMultiOp>& ops,
                                     std::vector<std::string>& statuses,
                                     Multi multi, Enqueue enqueue, Wait wait,
                                     Resolve resolve, Prepare prepare) {
    return BlobfsFileEnvServer::DeleteBatchWithVersions_<size_t>(
        request, items, ops, statuses, multi, enqueue, wait, resolve, prepare);
  }

  template <class Read, class Prepare, class Publish>
  static void Reserve(ReserveFilePbReply& response, Read read, Prepare prepare,
                      Publish publish) {
    BlobfsFileEnvServer::ReserveFileWithCas_(response, read, prepare, publish);
  }
  template <class Read, class DeleteZk, class DeletePhysical>
  static leveldb::Status DeleteDeferred(const DeleteFilePbArg& arg, Read read,
                                        DeleteZk delete_zk,
                                        DeletePhysical physical) {
    return BlobfsFileEnvServer::DeleteDeferredFile_(arg, read, delete_zk,
                                                    physical);
  }

  template <class Read, class Publish>
  static bool Fence(const SlotReplaceRecord& record, int32_t* pool_version,
                    Read read, Publish publish) {
    return BlobfsFileEnvServer::FencePoolReady_(record, pool_version, read,
                                                publish);
  }
};

TEST(BlobfsFileRpc, SameNameCreateRespectsWriterAndPublication) {
  using Peer = BlobfsFileRpcTestPeer;
  using Action = Peer::Action;
  const BlobfsWriterId writer{5, 18}, previous{5, 17};
  BlobfsDistributedFileMeta published;
  EXPECT_EQ(
      Peer::CheckCreate(writer, &writer, true, 4096, 4096, nullptr, false),
      Action::kReuse);
  EXPECT_EQ(
      Peer::CheckCreate(previous, &writer, true, 4096, 4096, nullptr, false),
      Action::kConflict);
  EXPECT_EQ(
      Peer::CheckCreate(previous, &writer, false, 4096, 4096, nullptr, true),
      Action::kRecreate);
  EXPECT_EQ(
      Peer::CheckCreate(previous, &writer, true, 4096, 4096, &published, true),
      Action::kExists);
  EXPECT_EQ(Peer::CheckCreate({}, nullptr, true, 4096, 4096, nullptr, false),
            Action::kPublish);
  EXPECT_EQ(
      Peer::CheckCreate({}, nullptr, false, 4096, 4096, &published, false),
      Action::kExists);
  EXPECT_EQ(Peer::CheckCreate({}, nullptr, true, 4096, 8192, &published, false),
            Action::kExists);
  EXPECT_EQ(Peer::CheckCreate({}, nullptr, true, 4096, 4096, &published, false),
            Action::kReuse);
  published.SetCurrentUsedSize(1);
  EXPECT_EQ(Peer::CheckCreate({}, nullptr, true, 4096, 4096, &published, false),
            Action::kExists);
  published.SetCurrentUsedSize(0);
  published.SetWhichClient(-1);
  EXPECT_EQ(Peer::CheckCreate({}, nullptr, true, 4096, 4096, &published, false),
            Action::kExists);
}

TEST(BlobfsFileRpc, ReclaimCreditsOnlyTheOccupiedDiskOnce) {
  BlobfsFileRpcTestPeer::Files files;
  StorageNodeFsMetaManager a, b;
  std::atomic<int64_t> left_a{1024}, left_b{8192};
  const std::string name = "000123.ldb";
  files.Set(name, &a);
  int deletes = 0;
  auto remove = [&](auto* manager, const auto& file) {
    EXPECT_EQ(manager, &a);
    EXPECT_EQ(file, name);
    ++deletes;
    return deletes == 1 ? -EBUSY : 0;
  };
  EXPECT_FALSE(files.Reclaim(name, &b, 4096, left_b, remove));
  EXPECT_FALSE(files.Reclaim(name, &a, 4096, left_a, remove));
  EXPECT_EQ(files.Find(name), &a);
  EXPECT_EQ(left_a, 1024);
  EXPECT_TRUE(files.Reclaim(name, &a, 4096, left_a, remove));
  EXPECT_EQ(files.Find(name), nullptr);
  files.Set(name, &b);
  EXPECT_FALSE(files.Reclaim(name, &a, 4096, left_a, remove));
  EXPECT_EQ(deletes, 2);
  EXPECT_EQ(left_a, 5120);
  EXPECT_EQ(left_b, 8192);
}

TEST(BlobfsFileRpc, DeferredDeleteProtectsPublishedFiles) {
  for (int version : {-1, 3, 4}) {
    DeleteFilePbArg arg;
    arg.set_file_name("000123.ldb");
    arg.set_has_expected_zk_version(version >= 0);
    arg.set_expected_zk_version(version);
    arg.set_defer_zk(true);
    arg.set_storage_node_name("Node4n1");
    BlobfsDistributedFileMeta meta;
    meta.SetStorageNodeName(arg.storage_node_name());
    meta.SetFileSize(4096);
    meta.SetClusterList({10});
    const auto bytes = meta.EncodeMeta();
    std::vector<std::string> events;
    const auto status = BlobfsFileRpcTestPeer::DeleteDeferred(
        arg,
        [&](std::string* encoded, int32_t* version) {
          events.push_back("read");
          if (arg.expected_zk_version() < 0)
            return leveldb::Status::NotFound("missing");
          *version = 4;
          encoded->assign(bytes.begin(), bytes.end());
          return leveldb::Status::OK();
        },
        [&](int32_t version) {
          EXPECT_EQ(version, 4);
          events.push_back("delete znode");
          return leveldb::Status::OK();
        },
        [&](const BlobfsDistributedFileMeta* published, auto delete_zk) {
          EXPECT_EQ(published != nullptr, version == 4);
          auto deleted = delete_zk();
          if (deleted.ok()) events.push_back(arg.file_name());
          return deleted;
        });
    if (version == 3) {
      EXPECT_TRUE(status.IsAborted());
      EXPECT_EQ(events, std::vector<std::string>{"read"});
      continue;
    }
    ASSERT_TRUE(status.ok());
    std::vector<std::string> expected{"read"};
    if (version == 4) expected.push_back("delete znode");
    expected.push_back(arg.file_name());
    EXPECT_EQ(events, expected);
  }
}

TEST(BlobfsFileRpc, VersionedDeleteReadsAuthoritativeMetadataOnMismatch) {
  StorageNodeFsMetaManager cached_manager;
  StorageNodeFsMetaManager current_manager;
  BlobfsDistributedFileMeta meta;
  meta.SetStorageNodeName("Node4n1");
  meta.SetFileSize(4096);
  meta.SetClusterList({10});
  const auto encoded = meta.EncodeMeta();

  for (const bool stale : {false, true}) {
    BlobfsFileRpcTestPeer::DeleteTarget target{&cached_manager, 1024, false};
    std::vector<int> events;
    const auto status = BlobfsFileRpcTestPeer::DeletePublished(
        2, &target,
        [&](std::string* data, int32_t* version) {
          events.push_back(-1);
          data->assign(encoded.begin(), encoded.end());
          *version = 3;
          return leveldb::Status::OK();
        },
        [&](int32_t version) {
          events.push_back(version);
          return stale && version == 2 ? leveldb::Status::Aborted("bad version")
                                       : leveldb::Status::OK();
        },
        [&](const BlobfsDistributedFileMeta& decoded) {
          EXPECT_EQ("Node4n1", decoded.GetStorageNodeName());
          return &current_manager;
        });
    ASSERT_TRUE(status.ok());
    if (stale) {
      EXPECT_EQ((std::vector<int>{2, -1, 3}), events);
      EXPECT_EQ(&current_manager, target.manager);
      EXPECT_EQ(4096, target.size);
    } else {
      EXPECT_EQ((std::vector<int>{2}), events);
      EXPECT_EQ(&cached_manager, target.manager);
      EXPECT_EQ(1024, target.size);
    }
  }
}

TEST(BlobfsFileRpc, BatchDeleteUsesOneMultiAndFetchesAfterVersionConflict) {
  const std::vector<ZkMultiOp> ops{
      {ZkMultiOp::kDelete, "/b0/p0/first", 0, {}},
      {ZkMultiOp::kDelete, "/b1/p0/second", 7, {}}};
  StorageNodeFsMetaManager manager;
  DeleteFilesBatchPbArg request;
  request.add_items();
  request.add_items();
  for (const auto& multi_result :
       {leveldb::Status::OK(), leveldb::Status::Aborted("bad version"),
        leveldb::Status::NotFound("missing"),
        leveldb::Status::IOError("outcome uncertain")}) {
    const bool fetch = multi_result.IsAborted() || multi_result.IsNotFound();
    std::vector<BlobfsFileRpcTestPeer::DeleteBatchItem> items{
        {0, 0, "first", 0, ops[0].path, {&manager, 10, false}},
        {1, 1, "second", 0, ops[1].path, {&manager, 10, false}}};
    std::vector<std::string> statuses(items.size());
    std::vector<std::string> events;
    size_t multi_calls = 0;
    const auto status = BlobfsFileRpcTestPeer::DeleteBatch(
        request, items, ops, statuses,
        [&](const std::vector<ZkMultiOp>& deletes) {
          events.push_back("multi");
          const bool cached = multi_calls++ == 0;
          EXPECT_EQ(ops.size(), deletes.size());
          for (size_t i = 0; i < deletes.size() && i < ops.size(); ++i) {
            EXPECT_EQ(ZkMultiOp::kDelete, deletes[i].type);
            EXPECT_EQ(ops[i].path, deletes[i].path);
            EXPECT_EQ(cached ? ops[i].version : ops[i].version + 1,
                      deletes[i].version);
          }
          return cached ? multi_result : leveldb::Status::OK();
        },
        [&](const std::string& path, size_t* pending) {
          events.push_back("enqueue");
          *pending = path == ops[0].path ? 0 : 1;
          return leveldb::Status::OK();
        },
        [&](size_t pending, BlobfsDistributedFileMeta* meta) {
          events.push_back("wait");
          meta->SetZkVersion(ops[pending].version + 1);
          return leveldb::Status::OK();
        },
        [&](const auto&, const auto&) { return &manager; },
        [](const auto&, auto&) {
          ADD_FAILURE() << "per-item fallback ran";
          return leveldb::Status::OK();
        });
    EXPECT_EQ(multi_result.IsIOError(), status.IsIOError());
    const std::vector<std::string> expected =
        fetch ? std::vector<std::string>{"multi", "enqueue", "enqueue",
                                         "wait",  "wait",    "multi"}
              : std::vector<std::string>{"multi"};
    EXPECT_EQ(expected, events);
  }
}

TEST(BlobfsFileRpc, BatchDeleteFetchSkipsMissingAndFallsBackOnlyForConflicts) {
  StorageNodeFsMetaManager manager;
  DeleteFilesBatchPbArg request;
  for (size_t i = 0; i < 4; ++i) request.add_items();
  request.mutable_items(0)->set_defer_zk(true);
  const std::vector<ZkMultiOp> cached{{ZkMultiOp::kDelete, "/found", 1, {}}};
  for (const auto& multi_result :
       {leveldb::Status::OK(), leveldb::Status::Aborted("bad version"),
        leveldb::Status::NotFound("raced with delete"),
        leveldb::Status::IOError("outcome uncertain")}) {
    std::vector<BlobfsFileRpcTestPeer::DeleteBatchItem> items{
        {1, 0, "found", 0, "/found", {&manager, 10, false}},
        {3, 0, "missing", 0, "/missing", {}},
        {0, 0, "deferred", 0, "/deferred", {}},
        {2, 0, "error", 0, "/error", {}}};
    std::vector<std::string> statuses(items.size());
    std::vector<std::string> events;
    const auto status = BlobfsFileRpcTestPeer::DeleteBatch(
        request, items, cached, statuses,
        [&](const std::vector<ZkMultiOp>& deletes) {
          events.push_back("multi");
          EXPECT_EQ(1, deletes.size());
          if (!deletes.empty()) {
            EXPECT_EQ("/found", deletes.front().path);
            EXPECT_EQ(2, deletes.front().version);
          }
          return multi_result;
        },
        [&](const std::string& path, size_t* pending) {
          events.push_back("enqueue " + path);
          *pending = path == "/found" ? 0 : 1;
          return path == "/error"
                     ? leveldb::Status::IOError("read submit failed")
                     : leveldb::Status::OK();
        },
        [&](size_t pending, BlobfsDistributedFileMeta* meta) {
          events.push_back("wait");
          if (pending == 1) return leveldb::Status::NotFound("missing");
          meta->SetZkVersion(2);
          meta->SetFileSize(4096);
          return leveldb::Status::OK();
        },
        [&](const auto&, const auto&) { return &manager; },
        [&](const DeleteFilePbArg&, auto& item) {
          EXPECT_EQ(nullptr, item.target.manager);
          events.push_back("prepare " + item.path);
          return leveldb::Status::OK();
        });
    std::vector<std::string> expected{"enqueue /found", "enqueue /missing",
                                      "enqueue /error", "wait",
                                      "wait",           "multi"};
    if (multi_result.IsAborted() || multi_result.IsNotFound()) {
      expected.push_back("prepare /found");
    }
    if (!multi_result.IsIOError()) expected.push_back("prepare /deferred");
    EXPECT_EQ(expected, events);
    EXPECT_EQ(multi_result.IsIOError(), status.IsIOError());
    EXPECT_TRUE(statuses[3].empty());
    EXPECT_EQ(nullptr, items[1].target.manager);
    EXPECT_NE(std::string::npos, statuses[2].find("read submit failed"));
    if (multi_result.ok()) {
      EXPECT_EQ(&manager, items[0].target.manager);
      EXPECT_EQ(4096, items[0].target.size);
    }
  }
}

TEST(BlobfsFileRpc, ReplacementClearsAdmissionOnlyOnceAndStopsOnBadVersion) {
  SlotReplaceRecord replacement{
      0, 3, "rebuilding", {{"bdev", "old", "new", "nqn", "4420"}}};
  int32_t pool_version = 12;
  int multi_calls = 0;
  std::string marker = "2";
  auto fence = [&](const leveldb::Status& result) {
    return BlobfsFileRpcTestPeer::Fence(
        replacement, &pool_version,
        [&](auto* data, auto* version) {
          *data = marker;
          *version = 12;
          return leveldb::Status::OK();
        },
        [&](bool exists, int32_t version, const std::string& new_marker) {
          EXPECT_TRUE(exists);
          EXPECT_EQ(version, 12);
          EXPECT_EQ(pool_version, -1);
          EXPECT_EQ(new_marker, "rebuilding:3");
          ++multi_calls;
          if (result.ok()) marker = new_marker;
          return result;
        });
  };
  EXPECT_FALSE(fence(leveldb::Status::Aborted("bad version")));
  EXPECT_EQ(marker, "2");
  EXPECT_TRUE(fence(leveldb::Status::OK()));
  EXPECT_TRUE(fence(leveldb::Status::OK()));
  EXPECT_EQ(multi_calls, 2);
}

struct BlobfsScanTestPeer {
  using Snapshot = BlobfsFileEnvServer::PartitionDirectorySnapshot;
  static constexpr auto CountUnpublished =
      BlobfsFileEnvServer::CountUnpublishedSsts_;

  template <class List, class Fetch, class Resolve>
  static leveldb::Status Scan(Snapshot* snapshot, int32_t known_cversion,
                              List list, Fetch fetch, Resolve resolve) {
    return BlobfsFileEnvServer::ScanPartitionDirectory(
        2, 0, 4, known_cversion, snapshot, list, fetch, resolve);
  }
};

TEST(BlobfsProxyReconcile, CountsOnlyUnpublishedSstsOfTheDrainedBoot) {
  const BlobfsWriterId writer{5, 18};
  std::map<std::string, std::string> published{{"000001.ldb", "disk"}};
  auto count = [&](const std::string& storage) {
    return BlobfsScanTestPeer::CountUnpublished(
        {5, 18}, storage,
        {{"000001.ldb", 4096, writer},
         {"000002.ldb", 0, writer},
         {"000003.ldb", 4096, BlobfsWriterId{5, 19}},
         {"000004.ldb", 4096, BlobfsWriterId{4, 18}},
         {"000005.log", 4096, writer},
         {"L0", 4096, std::nullopt}},
        published);
  };
  EXPECT_EQ(count("disk"), 1u);
  published["000002.ldb"] = "disk";
  EXPECT_EQ(count("disk"), 0u);
  EXPECT_EQ(count("other"), 2u);
}

TEST(BlobfsProxyReconcile, ScansOnlyTheRequestedPartition) {
  const std::map<std::string, std::vector<std::string>> directories{
      {"/b2/p0", {"MANIFEST-000001"}}, {"/b2/p1", {"foreign.ldb"}}};
  int32_t cversion = 6;
  size_t reads = 0;
  const auto list = [&](const std::string& path, auto* names, auto* version) {
    EXPECT_EQ(path, "/b2/p0");
    *names = directories.at(path);
    *version = cversion;
    return leveldb::Status::OK();
  };
  const auto fetch = [&](const auto& paths, auto* metas, auto* statuses) {
    EXPECT_EQ(paths, (std::vector<std::string>{"/b2/p0/MANIFEST-000001"}));
    reads += paths.size();
    metas->resize(paths.size());
    statuses->resize(paths.size());
  };
  const auto resolve = [](const auto&) { return std::optional<uint32_t>(0); };

  BlobfsScanTestPeer::Snapshot first;
  ASSERT_TRUE(BlobfsScanTestPeer::Scan(&first, -1, list, fetch, resolve).ok());
  ASSERT_EQ(first.files.size(), 1u);
  EXPECT_EQ(first.files.front().name, "MANIFEST-000001");
  EXPECT_EQ(first.cversion, cversion);

  BlobfsScanTestPeer::Snapshot unchanged;
  ASSERT_TRUE(
      BlobfsScanTestPeer::Scan(&unchanged, first.cversion, list, fetch, resolve)
          .ok());
  EXPECT_EQ(reads, 1u);

  ++cversion;
  BlobfsScanTestPeer::Snapshot changed;
  ASSERT_TRUE(
      BlobfsScanTestPeer::Scan(&changed, first.cversion, list, fetch, resolve)
          .ok());
  EXPECT_EQ(reads, 2u);
  EXPECT_EQ(changed.cversion, cversion);
}

TEST(BlobfsProxyReconcile, RejectsWrongDirectoryAndPhysicalPartition) {
  const auto other = "000123.ldb";
  ASSERT_NE(InitialPartitionForFile(other, 4), 0u);
  const auto resolve = [](const auto&) { return std::optional<uint32_t>(1); };
  const auto fetch = [](const auto& paths, auto* metas, auto* statuses) {
    EXPECT_EQ(paths, (std::vector<std::string>{"/b2/p0/MANIFEST-000001"}));
    metas->resize(paths.size());
    statuses->resize(paths.size());
  };
  for (const auto* name : {other, "MANIFEST-000001"}) {
    auto list = [&](const auto&, auto* names, auto* version) {
      *names = {name};
      *version = 1;
      return leveldb::Status::OK();
    };
    BlobfsScanTestPeer::Snapshot snapshot;
    EXPECT_TRUE(BlobfsScanTestPeer::Scan(&snapshot, -1, list, fetch, resolve)
                    .IsCorruption());
    EXPECT_TRUE(snapshot.files.empty());
  }
}

TEST(BlobfsFileRpc, SerializesOnlyConflictingKeys) {
  using namespace std::chrono_literals;
  using Keys = BlobfsFileRpcTestPeer::Keys;
  Keys keys;
  const std::string a = "a";
  const std::string c = "c";
  std::future<void> same_key;
  std::future<void> independent;
  {
    Keys::Guard first(keys, 0, a);
    std::promise<void> trying;
    auto started = trying.get_future();
    same_key = std::async(std::launch::async,
                          [&keys, &a, trying = std::move(trying)]() mutable {
                            trying.set_value();
                            Keys::Guard second(keys, 0, a);
                          });
    started.wait();
    independent = std::async(std::launch::async, [&] {
      Keys::Guard other_file(keys, 0, c);
      Keys::Guard other_copy(keys, 1, a);
    });
    EXPECT_EQ(independent.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(same_key.wait_for(0ms), std::future_status::timeout);
  }
  EXPECT_EQ(same_key.wait_for(2s), std::future_status::ready);
}

TEST(BlobfsFileRpc, SlotGateDrainsMovedSharedGuards) {
  using namespace std::chrono_literals;
  BlobfsFileRpcTestPeer::SlotGate gate;
  BlobfsFileRpcTestPeer::SlotGate other_gate;
  std::promise<void> waiting;
  std::promise<void> entered;
  std::promise<void> release_exclusive;
  auto waiting_future = waiting.get_future();
  auto entered_future = entered.get_future();
  auto release_future = release_exclusive.get_future();
  auto shared = gate.AcquireShared();
  auto other = other_gate.AcquireShared();
  std::swap(shared, other);
  auto exclusive = std::async(std::launch::async, [&] {
    waiting.set_value();
    auto guard = gate.AcquireExclusive();
    entered.set_value();
    release_future.wait();
  });
  waiting_future.wait();
  EXPECT_EQ(entered_future.wait_for(10ms), std::future_status::timeout);
  std::thread releaser([&, guard = std::move(other)]() mutable {
    guard = other_gate.AcquireShared();
  });
  releaser.join();
  EXPECT_EQ(entered_future.wait_for(2s), std::future_status::ready);
  auto later_reader =
      std::async(std::launch::async, [&] { return gate.AcquireShared(); });
  EXPECT_EQ(later_reader.wait_for(10ms), std::future_status::timeout);
  release_exclusive.set_value();
  EXPECT_EQ(later_reader.wait_for(2s), std::future_status::ready);
  exclusive.get();
}

TEST(BlobfsFileRpc, PhysicalQueueSharesFifoWithSyncWaiters) {
  using namespace std::chrono_literals;
  BlobfsFileRpcTestPeer::FileOpMutex queue;
  std::atomic<int> started{0};
  queue.SubmitAsync([&] { EXPECT_EQ(started.fetch_add(1), 0); });
  queue.SubmitAsync([&] { EXPECT_EQ(started.fetch_add(1), 1); });
  EXPECT_EQ(started.load(), 1);

  auto synchronous = std::async(std::launch::async, [&] {
    std::lock_guard lock(queue);
    EXPECT_EQ(started.fetch_add(1), 2);
  });
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (queue.pending_ops.load() != 3 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  EXPECT_EQ(queue.pending_ops.load(), 3u);
  queue.SubmitAsync([&] {
    EXPECT_EQ(started.fetch_add(1), 3);
    queue.FinishOne();
  });

  EXPECT_EQ(queue.pending_ops.load(), 4u);
  queue.FinishOne();
  EXPECT_EQ(queue.pending_ops.load(), 3u);
  EXPECT_EQ(started.load(), 2);
  queue.FinishOne();
  EXPECT_EQ(synchronous.wait_for(2s), std::future_status::ready);
  synchronous.get();
  EXPECT_EQ(queue.pending_ops.load(), 0u);
  EXPECT_EQ(started.load(), 4);
}

TEST(BlobfsFileRpc, FileOpMutexHighPriorityPreemptsLowWithAntiStarvation) {
  BlobfsFileRpcTestPeer::FileOpMutex queue;
  std::vector<int> started;
  queue.SubmitAsync([] {});
  for (int i = 0; i < 5; ++i) {
    queue.SubmitAsync(
        [&queue, &started, i] {
          started.push_back(i + 1);
          queue.FinishOne();
        },
        true);
  }
  for (int i = 0; i < 2; ++i) {
    queue.SubmitAsync(
        [&queue, &started, i] {
          started.push_back(i + 6);
          queue.FinishOne();
        },
        false);
  }
  EXPECT_EQ(queue.pending_ops.load(), 8u);
  queue.FinishOne();
  EXPECT_EQ(started, (std::vector<int>{1, 2, 3, 4, 6, 5, 7}));
  EXPECT_EQ(queue.pending_ops.load(), 0u);
}

TEST(BlobfsFileRpc, ReserveReadsAgainOnlyAfterCasConflict) {
  for (bool conflict : {false, true}) {
    ReserveFilePbReply reply;
    int reads = 0;
    int resizes = 0;
    int writes = 0;
    BlobfsFileRpcTestPeer::Reserve(
        reply,
        [&](auto& meta, std::string& data, int32_t& version, bool first_read) {
          EXPECT_EQ(first_read, reads == 0);
          version = ++reads;
          meta.SetStorageNodeName("storage");
          meta.SetFileSize(10);
          meta.SetCurrentUsedSize(version);
          const auto encoded = meta.EncodeMeta();
          data.assign(encoded.data(), encoded.size());
          return true;
        },
        [&](auto& meta, auto* old_clusters) {
          EXPECT_EQ(reads, 1);
          ++resizes;
          *old_clusters = meta.GetClusterList();
          meta.SetFileSize(20);
          return true;
        },
        [&](const auto&, int32_t version, int32_t* new_version) {
          EXPECT_EQ(version, ++writes);
          if (conflict && writes == 1)
            return leveldb::Status::Aborted("version");
          *new_version = version + 1;
          return leveldb::Status::OK();
        });
    EXPECT_TRUE(reply.status().empty()) << reply.status();
    EXPECT_EQ(reads, conflict ? 2 : 1);
    EXPECT_EQ(writes, reads);
    EXPECT_EQ(resizes, 1);
    EXPECT_EQ(reply.zk_version(), reads + 1);
  }
}

TEST(BlobfsProxyReconcile, LargerPhysicalAllocationRepairsMatchingEntry) {
  const ReconcileFile zk{"000123.ldb", "Node3n1", {1, 2}, 10};
  const ReconcileFile blob{"000123.ldb", "Node3n1", {1, 2, 3}, 20};
  const auto plan = ReconcileBlobfsB({zk}, {blob}, {}, false, false);
  ASSERT_FALSE(plan.fail_closed) << plan.reason;
  ASSERT_EQ(plan.zk_set.size(), 1u);
  EXPECT_EQ(plan.zk_set[0].name, "000123.ldb");
  EXPECT_EQ(plan.zk_set[0].storage, blob.storage);
  EXPECT_EQ(plan.zk_set[0].size, blob.size);
  EXPECT_EQ(plan.zk_set[0].clusters, blob.clusters);
}

TEST(BlobfsProxyReconcile,
     VersionConflictReevaluatesLatestPlacementAndCapacity) {
  const ReconcileFile physical{"000123.ldb", "Node3n1", {1, 2, 3}, 20};
  EXPECT_EQ(DecideBlobfsRepair({"000123.ldb", "Node3n1", {1, 2}, 10}, physical),
            ReconcileRepair::kUpdate);
  EXPECT_EQ(DecideBlobfsRepair(physical, physical), ReconcileRepair::kKeep);
  EXPECT_EQ(
      DecideBlobfsRepair({"000123.ldb", "Node3n1", {1, 2, 3, 4}, 30}, physical),
      ReconcileRepair::kKeep);
  EXPECT_EQ(
      DecideBlobfsRepair({"000123.ldb", "Node3n1", {5, 6, 7}, 20}, physical),
      ReconcileRepair::kConflict);
  EXPECT_EQ(
      DecideBlobfsRepair({"000123.ldb", "Node4n1", {1, 2, 3}, 20}, physical),
      ReconcileRepair::kConflict);
  EXPECT_EQ(
      DecideBlobfsRepair({"000456.ldb", "Node3n1", {1, 2, 3}, 20}, physical),
      ReconcileRepair::kConflict);
}

TEST(BlobfsProxyReconcile, OnlineReclaimRequiresUnpublishedDrainedBoot) {
  const ReconcileFile dead{"000001.ldb", "Node3n1", {}, 10, {5, 17}};
  const ReconcileFile live{"000002.ldb", "Node3n1", {}, 10, {5, 18}};
  const ReconcileFile installed{"000003.ldb", "Node3n1", {1}, 10, {7, 17}};
  const std::set<WriterBoot> drained{{5, 17}, {7, 17}};
  const auto plan = ReconcileBlobfsB({installed}, {dead, live, installed},
                                     drained, false, false);
  ASSERT_FALSE(plan.fail_closed) << plan.reason;
  EXPECT_TRUE(plan.blobfs_delete.empty());
  EXPECT_EQ(plan.online_reclaim, (std::set<WriterBoot>{{5, 17}}));
  EXPECT_TRUE(ReconcileBlobfsB({}, {dead}, drained, false, true)
                  .online_reclaim.empty());
  BlobfsFileRpcTestPeer::Files files;
  StorageNodeFsMetaManager disk;
  std::atomic<int64_t> left{20};
  std::vector<std::string> deleted;
  for (const auto& file : {dead, live, installed}) {
    files.Set(file.name, &disk);
    if (plan.online_reclaim.contains(file.writer)) {
      ASSERT_TRUE(files.Reclaim(file.name, &disk, file.size, left,
                                [&](auto*, const auto& name) {
                                  deleted.push_back(name);
                                  return 0;
                                }));
    }
  }
  EXPECT_EQ(deleted, std::vector<std::string>{dead.name});
  EXPECT_EQ(left, 30);
  EXPECT_EQ(files.Find(dead.name), nullptr);
  EXPECT_EQ(files.Find(live.name), &disk);
  EXPECT_EQ(files.Find(installed.name), &disk);
}

TEST(BlobfsProxyReconcile, UndecodableCopyPreservesOrphansAndChecksKnownFiles) {
  const ReconcileFile zk{"000001.ldb", "Node3n1", {1}, 10};
  const ReconcileFile resized{"000001.ldb", "Node3n1", {1, 2}, 20};
  const ReconcileFile orphan{"000002.ldb", "Node3n1", {}, 10};

  const auto paused = ReconcileBlobfsB({zk}, {resized, orphan}, {}, true, true);
  ASSERT_FALSE(paused.fail_closed) << paused.reason;
  EXPECT_TRUE(paused.orphan_gc_paused);
  EXPECT_TRUE(paused.blobfs_delete.empty());
  ASSERT_EQ(paused.zk_set.size(), 1u);
  EXPECT_EQ(paused.zk_set.front().size, resized.size);

  const auto healthy =
      ReconcileBlobfsB({zk}, {resized, orphan}, {}, true, false);
  EXPECT_FALSE(healthy.orphan_gc_paused);
  EXPECT_EQ(healthy.blobfs_delete, (std::vector<std::string>{"000002.ldb"}));
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {orphan}, {}, true, true).fail_closed);
  auto alias = zk;
  alias.name = "MANIFEST-200";
  EXPECT_TRUE(
      ReconcileBlobfsB({zk, alias}, {resized}, {}, true, true).fail_closed);
}

TEST(BlobfsProxyReconcile,
     RefreshedSnapshotProtectsNewReferencesAndUnknownObjects) {
  const ReconcileFile first{"000001.ldb", "Node3n1", {}, 10};
  const ReconcileFile second{"000002.ldb", "Node3n1", {}, 10};
  const auto initial = ReconcileBlobfsB({}, {first, second}, {}, true, false);
  ASSERT_EQ(initial.blobfs_delete.size(), 2u);

  auto refreshed = initial;
  ReconcileSnapshotOrphanFilter({"000001.ldb"}, false, &refreshed);
  EXPECT_FALSE(refreshed.orphan_gc_paused);
  EXPECT_EQ(refreshed.blobfs_delete, (std::vector<std::string>{"000002.ldb"}));

  auto corrupt = initial;
  ReconcileSnapshotOrphanFilter({"000001.ldb"}, true, &corrupt);
  EXPECT_TRUE(corrupt.orphan_gc_paused);
  EXPECT_TRUE(corrupt.blobfs_delete.empty());
}

TEST(BlobfsProxyReconcile, InconsistentNameOrPlacementFailsClosed) {
  const ReconcileFile zk{"000123.ldb", "Node3n1", {1, 2}, 10};
  const ReconcileFile physical{"000123.ldb", "Node3n1", {1, 2}, 10};
  auto duplicate = physical;
  duplicate.storage = "Node4n1";
  auto wrong_object = physical;
  wrong_object.name = "000456.ldb";
  auto smaller = physical;
  smaller.size = 5;
  auto wrong_clusters = physical;
  wrong_clusters.clusters = {3, 4};
  auto incomplete = zk;
  incomplete.clusters.clear();
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {}, {}, true, false).fail_closed);
  EXPECT_TRUE(
      ReconcileBlobfsB({zk}, {wrong_object}, {}, true, false).fail_closed);
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {duplicate}, {}, true, false).fail_closed);
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {smaller}, {}, true, false).fail_closed);
  EXPECT_TRUE(
      ReconcileBlobfsB({zk}, {wrong_clusters}, {}, true, false).fail_closed);
  EXPECT_TRUE(
      ReconcileBlobfsB({incomplete}, {physical}, {}, false, false).fail_closed);
  incomplete = zk;
  incomplete.name.clear();
  EXPECT_TRUE(
      ReconcileBlobfsB({incomplete}, {physical}, {}, false, false).fail_closed);
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {physical, duplicate}, {}, false, false)
                  .fail_closed);
}

TEST(BlobfsProxyReconcile, AlignReserveMoreBytes) {
  EXPECT_EQ(AlignBlobfsReserveMoreBytes(kBytesPerMB), kBytesPerMB);
  EXPECT_EQ(AlignBlobfsReserveMoreBytes(kBytesPerMB + 1), 2 * kBytesPerMB);
  constexpr uint64_t old_reservation = 64 * kBytesPerKB;
  constexpr uint64_t append_over_reservation = 1;
  const uint64_t target =
      AlignBlobfsReserveMoreBytes(old_reservation + append_over_reservation);
  EXPECT_EQ(target, kBytesPerMB);
  EXPECT_EQ(AlignBlobfsReserveMoreBytes(target), target);
}

TEST(BlobfsProxyReconcile, RequiresActualInitialSstLength) {
  const ReconcileFile zk{
      "000123.ldb", "Node3n1", {1}, kCompactionSstInitialFileBytes};
  ASSERT_EQ(zk.size, kBytesPerMB);
  auto physical = zk;
  physical.size = zk.size - 1;
  EXPECT_TRUE(ReconcileBlobfsB({zk}, {physical}, {}, false, false).fail_closed);
  physical.size = zk.size;
  const auto plan = ReconcileBlobfsB({zk}, {physical}, {}, false, false);
  EXPECT_FALSE(plan.fail_closed) << plan.reason;
  EXPECT_TRUE(plan.zk_set.empty());
}

}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
