#include "distributed_env_impl/spdk_file.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/distributed_env_server.h"
#include "db/compaction_authority.h"
#include "db/db_impl.h"
#include "db/filename.h"
#include "db/table_cache.h"
#include "util/mutexlock.h"
#include "helpers/memenv/memenv.h"
#include "distributed_env_util/const_value.h"

#include <chrono>
#include <cstring>
#include <future>
#include <utility>

#include "gtest/gtest.h"

namespace leveldb {
struct MainObsoleteFilesTestPeer {
  static constexpr auto IsPinned = DBImpl::ObsoleteFileIsPinned;
};
}  // namespace leveldb

namespace {

struct ZkFenceModel {
  std::map<std::string, std::pair<int32_t, std::string>> nodes;
  int transactions = 0;
  int read_error = ZOK;
};

ZkFenceModel* zk_model;

int CreateModelNode(const std::string& path, const char* data, int size) {
  const auto parent = path.substr(0, path.rfind('/'));
  if (!parent.empty() && !zk_model->nodes.contains(parent)) return ZNONODE;
  return zk_model->nodes
                 .try_emplace(path, 0, size > 0 ? std::string(data, size) : "")
                 .second
             ? ZOK
             : ZNODEEXISTS;
}

}  // namespace

extern "C" {

zhandle_t* zookeeper_init(const char*, watcher_fn watcher, int,
                          const clientid_t*, void* context, int) {
  auto* handle = reinterpret_cast<zhandle_t*>(zk_model);
  if (handle != nullptr)
    watcher(handle, ZOO_SESSION_EVENT, ZOO_CONNECTED_STATE, nullptr, context);
  return handle;
}

int zookeeper_close(zhandle_t*) { return ZOK; }

int zoo_recv_timeout(zhandle_t*) { return 3000; }

int zoo_acreate(zhandle_t*, const char* path, const char* data, int size,
                const ACL_vector*, int, string_completion_t done,
                const void* arg) {
  done(CreateModelNode(path, data, size), path, arg);
  return ZOK;
}

int zoo_acreate2(zhandle_t*, const char* path, const char* data, int size,
                 const ACL_vector*, int, string_stat_completion_t done,
                 const void* arg) {
  Stat stat{};
  done(CreateModelNode(path, data, size), path, &stat, arg);
  return ZOK;
}

int zoo_aget(zhandle_t*, const char* path, int, data_completion_t done,
             const void* arg) {
  if (zk_model->read_error != ZOK) return zk_model->read_error;
  const auto it = zk_model->nodes.find(path);
  if (it == zk_model->nodes.end()) {
    done(ZNONODE, nullptr, 0, nullptr, arg);
  } else {
    Stat stat{};
    stat.version = it->second.first;
    const auto& data = it->second.second;
    done(ZOK, data.data(), static_cast<int>(data.size()), &stat, arg);
  }
  return ZOK;
}

int zoo_aset(zhandle_t*, const char* path, const char* data, int size,
             int version, stat_completion_t done, const void* arg) {
  const auto it = zk_model->nodes.find(path);
  if (it == zk_model->nodes.end()) {
    done(ZNONODE, nullptr, arg);
  } else if (it->second.first != version) {
    done(ZBADVERSION, nullptr, arg);
  } else {
    Stat stat{};
    stat.version = ++it->second.first;
    it->second.second.assign(data, size);
    done(ZOK, &stat, arg);
  }
  return ZOK;
}

int zoo_amulti(zhandle_t*, int count, const zoo_op_t* ops,
               zoo_op_result_t* results, void_completion_t done,
               const void* arg) {
  ++zk_model->transactions;
  auto staged = zk_model->nodes;
  int status = ZOK;
  for (int i = 0; i < count && status == ZOK; ++i) {
    const auto& op = ops[i];
    if (op.type == ZOO_CHECK_OP) {
      const auto it = staged.find(op.check_op.path);
      if (it == staged.end())
        status = ZNONODE;
      else if (op.check_op.version >= 0 &&
               it->second.first != op.check_op.version)
        status = ZBADVERSION;
    } else if (op.type == ZOO_CREATE_OP) {
      const auto& create = op.create_op;
      if (!staged
               .try_emplace(create.path, 0,
                            std::string(create.data, create.datalen))
               .second) {
        status = ZNODEEXISTS;
      }
    } else if (op.type == ZOO_SETDATA_OP) {
      auto it = staged.find(op.set_op.path);
      if (it == staged.end())
        status = ZNONODE;
      else if (it->second.first != op.set_op.version)
        status = ZBADVERSION;
      else {
        op.set_op.stat->version = ++it->second.first;
        it->second.second.assign(op.set_op.data, op.set_op.datalen);
      }
    } else if (op.type == ZOO_DELETE_OP) {
      auto it = staged.find(op.delete_op.path);
      if (it == staged.end())
        status = ZNONODE;
      else if (it->second.first != op.delete_op.version)
        status = ZBADVERSION;
      else
        staged.erase(it);
    } else {
      status = ZUNIMPLEMENTED;
    }
    results[i].err = status;
  }
  if (status == ZOK) zk_model->nodes.swap(staged);
  done(status, arg);
  return ZOK;
}
}

namespace spdk_env {

TEST(BlobfsDistributedFileTest, InitialSizeMatchesTruncateRule) {
  EXPECT_EQ(BlobfsInitialFileSizeBytes(0), kMinFileSizeInMB * kBytesPerMB);
  EXPECT_EQ(BlobfsInitialFileSizeBytes(1), kMinFileSizeInMB * kBytesPerMB);
  EXPECT_EQ(BlobfsInitialFileSizeBytes(8), 8 * kBytesPerMB);
}

TEST(BlobfsDistributedFileTest, DecodeFromDropsIdentityNotInZkPayload) {
  BlobfsDistributedFileMeta src;
  src.SetFileName("000123.log");
  src.SetWhichCopy(1);
  src.SetFileSize(8 * kBytesPerMB);
  src.SetCurrentUsedSize(4096);
  src.SetStorageNodeName("node3");
  src.SetClusterList({10, 11, 12, 13, 14, 15, 16, 17});

  src.SetWhichClient(8);
  const auto bytes = src.EncodeMeta();
  src.SetZkVersion(9);
  src.SetActualPartition(2);
#ifdef ELSMTREE_BLOB_META
  src.SetCreateRpcNs(257);
#endif
  EXPECT_EQ(src.EncodeMeta(), bytes);
  BlobfsDistributedFileMeta moved(std::move(src));
  EXPECT_EQ(moved.GetActualPartition(), 2);
  EXPECT_EQ(src.GetActualPartition(), -1);
  EXPECT_EQ(moved.GetZkVersion(), 9);
  EXPECT_EQ(moved.GetWhichCopy(), 1);
  EXPECT_EQ(src.GetZkVersion(), -1);
  EXPECT_EQ(src.GetWhichCopy(), -1);
#ifdef ELSMTREE_BLOB_META
  EXPECT_EQ(moved.GetCreateRpcNs(), 257u);
  EXPECT_EQ(src.GetCreateRpcNs(), 0u);

  MakeAndRegisterWritableFilePbReply reply;
  BlobfsDistributedFileMeta2BlobfsDistributedFileMetaPb(moved, &reply);
  BlobfsDistributedFileMetaPb2BlobfsDistributedFileMeta(reply, &src);
  EXPECT_EQ(src.GetCreateRpcNs(), 257u);
#endif

  BlobfsDistributedFileMeta dst;
  dst.SetFileName("must-be-cleared");
  dst.SetWhichCopy(7);
  dst.SetActualPartition(3);
#ifdef ELSMTREE_BLOB_META
  dst.SetCreateRpcNs(257);
#endif
  ASSERT_TRUE(dst.DecodeFrom(bytes.data(), static_cast<int>(bytes.size())));
  EXPECT_EQ(dst.GetActualPartition(), -1);
  EXPECT_EQ(dst.GetFileSize(), 8 * kBytesPerMB);
  EXPECT_EQ(dst.GetStorageNodeName(), "node3");
  EXPECT_EQ(dst.GetClusterList().size(), 8u);
  EXPECT_TRUE(dst.GetFileName().empty())
      << "ZK payload has no file_name; callers must restore it after decode";
  EXPECT_TRUE(dst.HasCompleteBlobfsMeta());
  EXPECT_EQ(dst.GetWhichClient(), 8);
  EXPECT_EQ(dst.GetWhichCopy(), -1);
  EXPECT_EQ(dst.GetZkVersion(), -1);
#ifdef ELSMTREE_BLOB_META
  EXPECT_EQ(dst.GetCreateRpcNs(), 0u);
#endif
  EXPECT_FALSE(dst.IsDirty());
}

TEST(BlobfsDistributedFileTest, OrdinaryAndPoolValuesEndWithWalOwner) {
  for (const auto* name : {"000123.log", "L0"}) {
    BlobfsDistributedFileMeta meta;
    meta.SetFileName(name);
    meta.SetFileSize(4096);
    meta.SetClusterList({97});
    meta.SetStorageNodeName("disk");
    const int64_t owner = name[0] == 'L' ? UNKNOWN_WHICH_CLIENT : 5;
    meta.SetWhichClient(owner);
    const uint64_t header[] = {0, 4096, 1, 97};
    std::string bytes(reinterpret_cast<const char*>(header), sizeof(header));
    bytes.append("disk", 5);
    bytes.append(reinterpret_cast<const char*>(&owner), sizeof(owner));
    EXPECT_EQ(meta.EncodeMeta(), std::vector<char>(bytes.begin(), bytes.end()));
    ASSERT_TRUE(meta.DecodeFrom(bytes.data(), bytes.size()));
    EXPECT_TRUE(meta.GetFileName().empty());
    EXPECT_EQ(meta.GetWhichClient(), owner);
    bytes.push_back('\0');
    EXPECT_FALSE(meta.DecodeFrom(bytes.data(), bytes.size()));
  }
}

TEST(BlobfsDistributedFileTest, IncompleteMetaIsNotWritable) {
  BlobfsDistributedFileMeta empty;
  EXPECT_FALSE(empty.HasCompleteBlobfsMeta());
  empty.SetFileSize(kBytesPerMB);
  EXPECT_FALSE(empty.HasCompleteBlobfsMeta());
  empty.SetStorageNodeName("node3");
  EXPECT_FALSE(empty.HasCompleteBlobfsMeta());
  empty.SetClusterList({1});
  EXPECT_TRUE(empty.HasCompleteBlobfsMeta());
}

TEST(BlobfsDistributedFileTest, FileRpcNodeExistsIsRetryableExists) {
  EXPECT_TRUE(FileRpcStatusIsNodeExists("Invalid argument: zk: node exists"));
  EXPECT_FALSE(FileRpcStatusIsNodeExists("CreateFileSync_ failed"));
  EXPECT_FALSE(FileRpcStatusIsNodeExists(""));
}

namespace {

BlobfsDistributedFileMeta WritableMeta() {
  BlobfsDistributedFileMeta meta;
  meta.SetFileName("000123.log");
  meta.SetWhichCopy(1);
  meta.SetFileSize(8 * kBytesPerMB);
  meta.SetCurrentUsedSize(4096);
  meta.SetStorageNodeName("node3");
  meta.SetClusterList({10, 11, 12, 13, 14, 15, 16, 17});
  meta.SetWhichClient(3);
  meta.SetActualPartition(2);
  meta.SetZkVersion(4);
  meta.SetClean();
  return meta;
}

auto ReadMeta(const BlobfsDistributedFileMeta& meta, int32_t version,
              int& reads) {
  return [&, version](BlobfsDistributedFileMeta* latest) {
    ++reads;
    *latest = meta;
    latest->SetZkVersion(version);
    return leveldb::Status::OK();
  };
}

}  // namespace

DistributedEnvClient::DistributedEnvClient(ZkChildrenWatch& watch)
    : zk_client_(nullptr), members_watch_(watch) {}

struct DeferredFileCommitTestPeer {
  static void CheckWriterAdmission(BlobfsFileEnvServer& server,
                                   const CreateFilePbArg& request) {
    const auto caller = ComputeFenceZkPath(5, 44);
    auto& executor = server.GetComputeObjectGate_(caller);
    auto& writer =
        server.GetComputeObjectGate_(ComputeFenceZkPath(0, UINT64_MAX));
    executor.verified = true;
    writer.verified = true;
    EXPECT_FALSE(server.AdmitDeferredCreate_("", request));
    {
      auto create = server.AdmitDeferredCreate_(caller, request);
      ASSERT_TRUE(create);
      EXPECT_TRUE(create->second_guard);
      EXPECT_EQ(create->writer.node_id, 0u);
      EXPECT_EQ(create->writer.boot_inc, UINT64_MAX);
    }
    writer.closed = true;
    EXPECT_FALSE(server.AdmitDeferredCreate_(caller, request));
    CreateFilePbArg direct;
    direct.set_defer_zk(true);
    {
      auto create = server.AdmitDeferredCreate_(caller, direct);
      ASSERT_TRUE(create);
      EXPECT_FALSE(create->second_guard);
      EXPECT_EQ(create->writer.node_id, 5u);
      EXPECT_EQ(create->writer.boot_inc, 44u);
    }
    direct.set_writer_node_id(5);
    EXPECT_FALSE(server.AdmitDeferredCreate_(caller, direct));
    direct.set_writer_boot_inc(0);
    EXPECT_FALSE(server.AdmitDeferredCreate_(caller, direct));
    direct.set_writer_boot_inc(44);
    auto same = server.AdmitDeferredCreate_(caller, direct);
    ASSERT_TRUE(same);
    EXPECT_FALSE(same->second_guard);
    same.reset();
    writer.closed = false;
    {
      auto reverse = server.AdmitDeferredCreate_(
          ComputeFenceZkPath(0, UINT64_MAX), direct);
      ASSERT_TRUE(reverse);
      EXPECT_TRUE(reverse->second_guard);
      EXPECT_EQ(reverse->writer.node_id, 5u);
      EXPECT_EQ(reverse->writer.boot_inc, 44u);
    }
    executor.closed = true;
    EXPECT_FALSE(server.AdmitDeferredCreate_(caller, request));
  }

  static void CheckLookup(ZookeeperClient& zk, ZkFenceModel& model) {
    DistributedEnvClient client(zk.ChildrenWatch());
    client.zk_client_ = &zk;
    client.blobfs_layout_.partition_count = 1;
    BlobfsDistributedFileMeta meta;
    const auto lookup = [&] {
      return client.GetFileMetaSync(1, "/db/000123.log", meta);
    };
    EXPECT_TRUE(lookup().IsNotFound());
    model.read_error = ZCONNECTIONLOSS;
    EXPECT_TRUE(lookup().IsIOError());
    model.read_error = ZOK;
    auto& node =
        model.nodes[kZkRootNode + BlobfsFileZkPath(1, "000123.log", 1)];
    node = {4, "bad"};
    EXPECT_TRUE(lookup().IsCorruption());
    const auto bytes = WritableMeta().EncodeMeta();
    node.second.assign(bytes.begin(), bytes.end());
    ASSERT_TRUE(lookup().ok());
    EXPECT_EQ(meta.GetFileName(), "000123.log");
    EXPECT_EQ(meta.GetWhichCopy(), 1);
    EXPECT_EQ(meta.GetZkVersion(), 4);
    client.delete_hints_.Put(0, meta.GetFileName(), meta);
    client.delete_hints_.ClearSlot(1);
    DistributedEnvClient::FileDeleteHint hint;
    EXPECT_FALSE(client.delete_hints_.Take(1, meta.GetFileName(), &hint));
    ASSERT_TRUE(client.delete_hints_.Take(0, meta.GetFileName(), &hint));
    EXPECT_EQ(hint.zk_version, 4);
    EXPECT_EQ(hint.storage_node_name, meta.GetStorageNodeName());
    EXPECT_EQ(hint.file_size, meta.GetFileSize());
  }

  static leveldb::Status Update(ZookeeperClient* zk, const std::string& fence,
                                BlobfsDistributedFileMeta& meta) {
    DistributedEnvClient client(zk->ChildrenWatch());
    client.zk_client_ = zk;
    client.blobfs_layout_.partition_count = 2;
    client.blobfs_layout_.pools.resize(2);
    client.blobfs_layout_.pools[1].members.push_back(
        {"node3", kBlobfsLayoutClusterBytes, 20, 10});
    meta.SetActualPartition(1);
    return client.UpdatePublishedMeta_(fence, "/MANIFEST-000001", meta);
  }
  static leveldb::Status Delete(ZookeeperClient* zk, const std::string& fence) {
    StorageNodeFsMetaManager manager;
    BlobfsFileEnvServer::DeleteTarget target{&manager, 100, false};
    return BlobfsFileEnvServer::DeletePublishedFile_(
        0, &target,
        [](std::string*, int32_t*) {
          return leveldb::Status::IOError("unexpected retry");
        },
        [&](int32_t version) {
          return BlobfsFileEnvServer::CommitDelete_(zk, fence, "/000123.ldb",
                                                    version);
        },
        [](const auto&) -> StorageNodeFsMetaManager* { return nullptr; });
  }
  static leveldb::Status Fence(ZookeeperClient* zk,
                               leveldb::ProcessIdentity identity,
                               const std::string& ip) {
    return DistributedEnvClient::FenceComputeBinding_(
        zk, identity.physical_node_id, identity.boot_inc, ip);
  }
};

struct InstallModel {
  explicit InstallModel(ZkFenceModel* model) { zk_model = model; }
  ~InstallModel() { zk_model = nullptr; }
};

TEST(BlobfsDistributedFileTest, ReplicaFlushWriterRequiresBothComputeBoots) {
  const leveldb::ProcessIdentity initiator{0, UINT64_MAX};
  MakeAndRegisterWritableFilePbArg registration;
  EXPECT_FALSE(ReplicaFlushWriter(registration));
  SetBlobfsWriter(&registration, initiator);
  MakeAndRegisterWritableFilePbArg received;
  ASSERT_TRUE(received.ParseFromString(registration.SerializeAsString()));
  const auto writer = ReplicaFlushWriter(received);
  ASSERT_EQ(writer, initiator);
  CreateFilePbArg create;
  create.set_defer_zk(true);
  SetBlobfsWriter(&create, *writer);
  CreateFilePbArg proxied;
  ASSERT_TRUE(proxied.ParseFromString(create.SerializeAsString()));
  ZkFenceModel model;
  InstallModel installed(&model);
  DistributedEnvApp app("unused", 3000);
  BlobfsFileEnvServer server(0, {}, 1, false, 5, "test", "", &app);
  model.read_error = ZCONNECTIONLOSS;
  DeferredFileCommitTestPeer::CheckWriterAdmission(server, proxied);
}

TEST(BlobfsDistributedFileTest, MetadataLookupDistinguishesMissingFromFailure) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  DeferredFileCommitTestPeer::CheckLookup(zk, model);
}

class ManifestStorage : public leveldb::EnvWrapper {
 public:
  ManifestStorage(leveldb::Env* env, ZookeeperClient* zk)
      : EnvWrapper(env), zk_(zk) {}
  ZookeeperClient* GetZookeeperClient() const override { return zk_; }
  int GetWhichCopy() const override { return 1; }
  leveldb::ProcessIdentity ComputeIdentity() const override { return {2, 17}; }
  leveldb::Status NewWritableFileWithEasyFileName(
      const std::string& file, leveldb::WritableFile** result, uint64_t,
      bool create_new, const leveldb::ProcessIdentity*) override {
    if (!create_new || FileExists("/db/" + file).ok())
      return leveldb::Status::IOError("MANIFEST must be new");
    return NewWritableFile("/db/" + file, result);
  }
  leveldb::Status ReportDataBlockUsed(const std::vector<uint64_t>&) override {
    return {};
  }

 private:
  ZookeeperClient* zk_;
};

TEST(BlobfsDistributedFileTest,
     CurrentDistinguishesMissingFailureAndCorruption) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  std::unique_ptr<leveldb::Env> mem(leveldb::NewMemEnv(leveldb::Env::Posix()));
  ManifestStorage storage(mem.get(), &zk);
  ASSERT_TRUE(
      leveldb::WriteStringToFile(mem.get(), "MANIFEST-000001\n", "/db/CURRENT")
          .ok());
  std::string current;
  auto read = [&] {
    return leveldb::ReadCurrentFile(&storage, "/db", 9, &current);
  };
  EXPECT_TRUE(read().IsNotFound());
  model.read_error = ZCONNECTIONLOSS;
  EXPECT_TRUE(read().IsIOError());
  model.read_error = ZOK;
  auto& node = model.nodes["/a/elsm/current/1/9"];
  for (auto value :
       {"", "MANIFEST-000000", "MANIFEST-1", "MANIFEST-000001\n",
        "dir/MANIFEST-000001", "000001.ldb", "MANIFEST-18446744073709551616"}) {
    node.second = value;
    EXPECT_TRUE(read().IsCorruption()) << value;
  }
  node.second = "MANIFEST-000019";
  EXPECT_TRUE(read().ok());
  EXPECT_EQ(current, node.second);
  EXPECT_TRUE(
      leveldb::ReadCurrentFile(&storage, "/db", 0, &current).IsNotFound());
}

TEST(BlobfsDistributedFileTest, EmptyPromotionSurvivesDescriptorGcAndReopen) {
  using namespace leveldb;
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  std::unique_ptr<Env> mem(NewMemEnv(Env::Posix()));
  ManifestStorage storage(mem.get(), &zk);
  const auto fence = kZkRootNode + ComputeFenceZkPath(2, 17);
  model.nodes[fence] = {0, ""};
  model.nodes[kZkRootNode + BlobfsPoolReadyZkPath(1, 0)] = {3, "9"};
  const SlotReplaceRecord record{1,
                                 9,
                                 "ready",
                                 {{"Node3n1", "10.10.1.4", "10.10.1.7",
                                   "nqn.2016-06.io.spdk:cnode3", "4420"}}};
  model.nodes[kZkRootNode + SlotReplaceZkPath(1)] = {
      2, FormatSlotReplaceRecord(record)};
  const std::string path = "/a/elsm/current/1/9";
  Options options;
  options.env = options.env_posix = options.spdk_env = &storage;
  options.which_copy = 1;
  InternalKeyComparator comparator(BytewiseComparator());
  TableCache cache("/db", options, 16, nullptr);
  CompactionReservationTable reservations(BytewiseComparator());
  auto open = [&] {
    auto vs = std::make_unique<VersionSet>("/db", &options, &cache, &comparator,
                                           nullptr);
    vs->type = kMain;
    vs->SetReservationTable(&reservations);
    return vs;
  };
  auto vs = open();
  ASSERT_TRUE(vs->NewDB(4, 9).ok());
  ASSERT_EQ(model.nodes.at(path).second, "MANIFEST-000004");
  EXPECT_TRUE(model.nodes.contains("/a/elsm/current/1"));
  EXPECT_TRUE(storage.FileExists("/db/CURRENT").IsNotFound());
  EXPECT_FALSE(vs->NewDB(5, 9).ok());
  ASSERT_EQ(model.nodes.at(path).second, "MANIFEST-000004");
  ASSERT_TRUE(
      WriteStringToFile(&storage, "interrupted", "/db/MANIFEST-000100").ok());
  ASSERT_TRUE(vs->ReservePromotionManifest(&storage, 9, 80).ok());
  FileSetAndMeta target;
  target.fileset.resize(config::kNumLevels);
  target.gc_meta = {1, 1, 18};
  target.last_sequence = 73;
  vs->InstallFailoverFileset(target);
  port::Mutex mu;
  {
    MutexLock lock(&mu);
    VersionEdit empty;
    ASSERT_TRUE(vs->PersistPromotion(&empty, &mu).ok());
  }
  ASSERT_EQ(model.nodes.at(path).second, "MANIFEST-000101");
  ASSERT_EQ(vs->ManifestFileNumber(), 101u);
  std::vector<std::string> files;
  ASSERT_TRUE(storage.GetChildren("/db", &files).ok());
  for (const auto& name : files) {
    uint64_t number;
    FileType kind;
    ASSERT_TRUE(ParseFileName(name, &number, &kind));
    if (!MainObsoleteFilesTestPeer::IsPinned(
            kind, number, -1, {}, vs->ManifestFileNumber(), 0, 0, {}))
      ASSERT_TRUE(storage.RemoveFile("/db/" + name).ok());
  }
  EXPECT_TRUE(storage.FileExists("/db/MANIFEST-000004").IsNotFound());
  vs = open();
  bool save = false;
  ASSERT_TRUE(vs->Recover(&save, false, 9).ok());
  EXPECT_EQ(vs->LastSequence(), 73u);
  EXPECT_EQ(vs->LastInstalledGcMeta(), target.gc_meta);
  EXPECT_EQ(vs->LogNumber(), 0u);
  int32_t version = 0;
  EXPECT_FALSE(PublishCurrentFile(&storage, "/db", 9, 102, &version).ok());
  version = model.nodes.at(path).first;
  model.nodes.at(fence).first++;
  EXPECT_TRUE(
      PublishCurrentFile(&storage, "/db", 9, 102, &version).IsAborted());
  EXPECT_TRUE(
      PublishCurrentFile(&storage, "/db", 10, 102, &version).IsAborted());
  EXPECT_EQ(model.nodes.at(path).second, "MANIFEST-000101");
}

TEST(BlobfsDistributedFileTest,
     TakeoverMissingCurrentLeavesAuthorityUntouched) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  leveldb::MainAuthorityRecord r{
      1,     leveldb::MainAuthorityState::kReady, 8, 41, "10.10.1.9:9000", 1,
      {2, 8}};
  ASSERT_TRUE(zk.CreateMainAuthority(r).ok());
  std::unique_ptr<leveldb::Env> mem(leveldb::NewMemEnv(leveldb::Env::Posix()));
  ManifestStorage storage(mem.get(), &zk);
  leveldb::Options options;
  options.type = leveldb::kMain;
  options.copy_cnt = 1;
  options.create_if_missing = true;
  options.spdk_env = &storage;
  leveldb::DB* db = nullptr;
  EXPECT_TRUE(leveldb::DBImpl::OpenForMainTakeover(options, "/missing", &db)
                  .IsNotFound());
  EXPECT_EQ(db, nullptr);
  EXPECT_TRUE(storage.FileExists("/missing/CURRENT").IsNotFound());
  int32_t version;
  leveldb::MainAuthorityRecord actual;
  ASSERT_TRUE(zk.ReadMainAuthority(&actual, &version).ok());
  EXPECT_EQ(version, 0);
  EXPECT_EQ(actual, r);
}

TEST(BlobfsDistributedFileTest, MainAuthorityVersionedStore) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  leveldb::MainAuthorityRecord r;
  r.authority_epoch = 1;
  r.main_rpc_endpoint = "10.10.1.3:9000";
  r.main_node_id = 2;
  r.main_boot_inc = 44;
  r.ordered_live_compute_nodes = {2, 5};
  ASSERT_TRUE(zk.CreateMainAuthority(r).ok());
  EXPECT_TRUE(zk.CreateMainAuthority(r).IsAborted());
  int32_t version = -1;
  ASSERT_TRUE(zk.ReadMainAuthority(&r, &version).ok());
  ASSERT_EQ(version, 0);
  r.state = leveldb::MainAuthorityState::kRecovering;
  r.main_node_id = 5;
  r.main_boot_inc++;
  r.main_rpc_endpoint = "10.10.1.6:9000";
  ++r.authority_epoch;
  ASSERT_TRUE(zk.WriteMainAuthorityCas(r, 0, &version).ok());
  EXPECT_EQ(version, 1);
  r.state = leveldb::MainAuthorityState::kReady;
  EXPECT_TRUE(zk.WriteMainAuthorityCas(r, 0, &version).IsAborted());
  ASSERT_TRUE(zk.WriteMainAuthorityCas(r, 1, &version).ok());
  EXPECT_EQ(version, 2);
}

TEST(BlobfsDistributedFileTest, OldMainCannotPublishManifestOrDelete) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  const auto fence = ComputeFenceZkPath(7, 43);
  model.nodes[kZkRootNode + fence] = {0, "live"};
  model.nodes["/a/000123.ldb"] = {0, "old"};
  auto meta = WritableMeta();
  meta.SetFileName("MANIFEST-000001");
  const auto data = meta.EncodeMeta();
  model.nodes["/a/MANIFEST-000001"] = {5,
                                       std::string(data.begin(), data.end())};
  meta.SetCurrentUsedSize(8192);
  ASSERT_TRUE(DeferredFileCommitTestPeer::Update(&zk, fence, meta).ok());
  EXPECT_EQ(meta.GetZkVersion(), 6);
  EXPECT_EQ(model.transactions, 2);
  model.nodes[kZkRootNode + fence].first++;
  const auto before = model.nodes;
  meta.SetCurrentUsedSize(16384);
  EXPECT_TRUE(DeferredFileCommitTestPeer::Update(&zk, fence, meta).IsAborted());
  EXPECT_TRUE(meta.IsDirty());
  EXPECT_TRUE(DeferredFileCommitTestPeer::Delete(&zk, fence).IsAborted());
  EXPECT_EQ(model.transactions, 4);
  EXPECT_EQ(model.nodes, before);

  const auto live = ComputeFenceZkPath(7, 44);
  model.nodes[kZkRootNode + live] = {0, "live"};
  ASSERT_TRUE(DeferredFileCommitTestPeer::Delete(&zk, live).ok());
  EXPECT_FALSE(model.nodes.contains("/a/000123.ldb"));
}

TEST(BlobfsDistributedFileTest, ComputeFenceRejectsEntireDeferredPublish) {
  ZkFenceModel model;
  InstallModel installed(&model);
  ZookeeperClient zk("unused", 3000);
  const leveldb::ProcessIdentity identity{7, 43};
  const std::string ip = "10.10.1.8";
  const auto fence = kZkRootNode + ComputeFenceZkPath(7, 43);
  const auto payload = BuildComputeHostNqn(7, 43) + " " + ip + " 43";
  ASSERT_TRUE(
      DistributedEnvClient::RegisterComputeBinding(&zk, identity, ip).ok());
  EXPECT_EQ(model.nodes.at(fence), std::make_pair(0, payload));
  EXPECT_TRUE(DistributedEnvClient::RegisterComputeBinding(&zk, identity, ip)
                  .IsInvalidArgument());
  const auto binding_nodes = model.nodes.size();

  const auto make_meta = [](const std::string& file) {
    auto meta = WritableMeta();
    meta.SetFileName(file);
    meta.SetZkVersion(-1);
    return meta;
  };
  auto a = make_meta("000101.ldb");
  auto b = make_meta("000102.ldb");
  ASSERT_TRUE(
      DistributedEnvClient::PublishFileMetasMulti(&zk, 1, {&a, &b}, identity)
          .ok());
  EXPECT_EQ(a.GetZkVersion(), 0);
  EXPECT_EQ(b.GetZkVersion(), 0);
  ASSERT_TRUE(DeferredFileCommitTestPeer::Fence(&zk, identity, ip).ok());
  ASSERT_TRUE(DeferredFileCommitTestPeer::Fence(&zk, identity, ip).ok());
  EXPECT_EQ(model.nodes.at(fence), std::make_pair(1, payload + " fenced"));

  auto c = make_meta("000103.ldb");
  auto d = make_meta("000104.ldb");
  EXPECT_TRUE(
      DistributedEnvClient::PublishFileMetasMulti(&zk, 1, {&c, &d}, identity)
          .IsAborted());
  EXPECT_EQ(c.GetZkVersion(), -1);
  EXPECT_EQ(d.GetZkVersion(), -1);
  EXPECT_EQ(model.nodes.size(), binding_nodes + 2);
  model.nodes.erase(fence);
  EXPECT_TRUE(
      DistributedEnvClient::PublishFileMetasMulti(&zk, 1, {&c, &d}, identity)
          .IsNotFound());
  EXPECT_EQ(model.nodes.size(), binding_nodes + 1);
  EXPECT_EQ(model.transactions, 3);
}

TEST(BlobfsDistributedFileTest, RejectsInvalidWireAndClearsAllFields) {
  const auto source = WritableMeta();
  auto reject = [&](const char* data, int size) {
    BlobfsDistributedFileMeta meta(source);
    EXPECT_FALSE(meta.DecodeFrom(data, size));
    EXPECT_FALSE(meta.HasCompleteBlobfsMeta());
    EXPECT_FALSE(meta.IsDirty());
    EXPECT_EQ(meta.GetFileSize(), 0u);
    EXPECT_EQ(meta.GetCurrentUsedSize(), 0u);
    EXPECT_TRUE(meta.GetClusterList().empty());
    EXPECT_TRUE(meta.GetStorageNodeName().empty());
    EXPECT_TRUE(meta.GetFileName().empty());
    EXPECT_EQ(meta.GetWhichCopy(), -1);
    EXPECT_EQ(meta.GetWhichClient(), UNKNOWN_WHICH_CLIENT);
    EXPECT_EQ(meta.GetActualPartition(), -1);
    EXPECT_EQ(meta.GetZkVersion(), -1);
  };

  auto bytes = source.EncodeMeta();
  reject(nullptr, bytes.size());
  reject(bytes.data(), -1);
  for (size_t size = 0; size < bytes.size(); ++size) {
    reject(bytes.data(), size);
  }
  bytes.push_back('x');
  reject(bytes.data(), bytes.size());

  auto invalid = source;
  invalid.SetCurrentUsedSize(source.GetFileSize() + 1);
  bytes = invalid.EncodeMeta();
  reject(bytes.data(), bytes.size());
  invalid.SetCurrentUsedSize(source.GetCurrentUsedSize());
  invalid.SetFileSize(0);
  bytes = invalid.EncodeMeta();
  reject(bytes.data(), bytes.size());
  invalid.SetFileSize(source.GetFileSize());
  invalid.SetStorageNodeName("");
  bytes = invalid.EncodeMeta();
  reject(bytes.data(), bytes.size());
  invalid.SetStorageNodeName(source.GetStorageNodeName());
  invalid.SetClusterList({});
  bytes = invalid.EncodeMeta();
  reject(bytes.data(), bytes.size());

  bytes = source.EncodeMeta();
  const uint64_t too_many = (1u << 20) + 1;
  std::memcpy(bytes.data() + 2 * sizeof(uint64_t), &too_many, sizeof(too_many));
  reject(bytes.data(), bytes.size());
}

TEST(BlobfsDistributedFileTest, ReplicaHandlePreservesVersionAndStartsClean) {
  const auto source = WritableMeta();
  MakeAndRegisterWritableFilePbReply reply;
  BlobfsDistributedFileMeta2BlobfsDistributedFileMetaPb(source, &reply);
  BlobfsDistributedFileMeta decoded;
  BlobfsDistributedFileMetaPb2BlobfsDistributedFileMeta(reply, &decoded);
  EXPECT_EQ(decoded.EncodeMeta(), source.EncodeMeta());
  EXPECT_EQ(decoded.GetFileName(), source.GetFileName());
  EXPECT_EQ(decoded.GetWhichCopy(), source.GetWhichCopy());
  EXPECT_EQ(decoded.GetZkVersion(), 4);
  EXPECT_EQ(decoded.GetWhichClient(), 3);
  EXPECT_FALSE(decoded.IsDirty());
}

TEST(BlobfsDistributedFileTest,
     CleanWritebackSkipsIoAndDirtyWritebackUsesVersion) {
  auto meta = WritableMeta();
  int sets = 0;
  int reads = 0;
  auto conditional_set = [&](const std::vector<char>& data, int32_t version,
                             int32_t* new_version) {
    ++sets;
    EXPECT_EQ(version, 5);
    EXPECT_EQ(data, meta.EncodeMeta());
    *new_version = 6;
    return leveldb::Status::OK();
  };
  meta.SetZkVersion(5);
  EXPECT_TRUE(
      PutFileMetaWithOps(meta, conditional_set, ReadMeta(meta, 0, reads)).ok());
  EXPECT_EQ(sets, 0);
  meta.SetCurrentUsedSize(8192);
  EXPECT_TRUE(
      PutFileMetaWithOps(meta, conditional_set, ReadMeta(meta, 0, reads)).ok());
  EXPECT_EQ(sets, 1);
  EXPECT_EQ(reads, 0);
  EXPECT_EQ(meta.GetZkVersion(), 6);
  EXPECT_FALSE(meta.IsDirty());
}

TEST(BlobfsDistributedFileTest, VersionConflictMergesLatestAndRetries) {
  auto meta = WritableMeta();
  auto latest = WritableMeta();
  meta.SetCurrentUsedSize(8192);
  latest.SetClusterList({10, 11, 12, 13, 14, 15, 16, 17, 18});
  latest.SetFileSize(9 * kBytesPerMB);
  latest.SetActualPartition(2);
  int sets = 0;
  int reads = 0;
  auto conditional_set = [&](const std::vector<char>& data, int32_t version,
                             int32_t* new_version) {
    if (++sets == 1) {
      EXPECT_EQ(version, 4);
      return leveldb::Status::Aborted("ZBADVERSION");
    }
    EXPECT_EQ(version, 7);
    BlobfsDistributedFileMeta retry;
    EXPECT_TRUE(retry.DecodeFrom(data.data(), data.size()));
    EXPECT_EQ(retry.GetCurrentUsedSize(), 8192u);
    EXPECT_EQ(retry.GetClusterList(), latest.GetClusterList());
    EXPECT_EQ(retry.GetFileSize(), latest.GetFileSize());
    EXPECT_EQ(retry.GetWhichClient(), 3);
    *new_version = 8;
    return leveldb::Status::OK();
  };
  EXPECT_TRUE(
      PutFileMetaWithOps(meta, conditional_set, ReadMeta(latest, 7, reads))
          .ok());
  EXPECT_EQ(sets, 2);
  EXPECT_EQ(reads, 1);
  EXPECT_EQ(meta.GetZkVersion(), 8);
  EXPECT_FALSE(meta.IsDirty());
}

TEST(BlobfsDistributedFileTest, WritebackReturnsIOErrorWithoutRereading) {
  auto meta = WritableMeta();
  meta.SetCurrentUsedSize(8192);
  int sets = 0;
  int reads = 0;
  const auto error = leveldb::Status::IOError("failed metadata write");
  auto conditional_set = [&](const std::vector<char>&, int32_t, int32_t*) {
    ++sets;
    return error;
  };
  const auto status =
      PutFileMetaWithOps(meta, conditional_set, ReadMeta(meta, 5, reads));
  EXPECT_EQ(status.ToString(), error.ToString());
  EXPECT_EQ(sets, 1);
  EXPECT_EQ(reads, 0);
  EXPECT_EQ(meta.GetZkVersion(), 4);
  EXPECT_TRUE(meta.IsDirty());
}

TEST(BlobfsDistributedFileTest,
     WritebackStopsOnReplacementMissingOrCorruptMeta) {
  auto meta = WritableMeta();
  auto latest = WritableMeta();
  meta.SetCurrentUsedSize(8192);
  latest.SetStorageNodeName("replacement");
  int sets = 0;
  int reads = 0;
  auto conditional_set = [&](const std::vector<char>&, int32_t version,
                             int32_t*) {
    ++sets;
    EXPECT_EQ(version, 4);
    return leveldb::Status::Aborted("ZBADVERSION");
  };
  auto status =
      PutFileMetaWithOps(meta, conditional_set, ReadMeta(latest, 6, reads));
  EXPECT_TRUE(status.IsCorruption());
  EXPECT_EQ(sets, 1);
  EXPECT_EQ(reads, 1);

  auto missing = [](BlobfsDistributedFileMeta*) {
    return leveldb::Status::NotFound("deleted");
  };
  EXPECT_TRUE(PutFileMetaWithOps(meta, conditional_set, missing).IsNotFound());
  auto corrupt = [](BlobfsDistributedFileMeta*) {
    return leveldb::Status::OK();
  };
  EXPECT_TRUE(
      PutFileMetaWithOps(meta, conditional_set, corrupt).IsCorruption());
  EXPECT_EQ(sets, 3);
  EXPECT_EQ(meta.GetZkVersion(), 4);
  EXPECT_TRUE(meta.IsDirty());
}

TEST(BlobfsDistributedFileTest, WritebackConflictRetriesAreBounded) {
  auto meta = WritableMeta();
  const auto latest = WritableMeta();
  meta.SetCurrentUsedSize(8192);
  int sets = 0;
  int reads = 0;
  auto conflict = [&](const std::vector<char>&, int32_t, int32_t*) {
    ++sets;
    return leveldb::Status::Aborted("ZBADVERSION");
  };
  const auto status =
      PutFileMetaWithOps(meta, conflict, ReadMeta(latest, 5, reads));
  EXPECT_TRUE(status.IsIOError());
  EXPECT_EQ(sets, 8);
  EXPECT_EQ(reads, 8);
  EXPECT_TRUE(meta.IsDirty());
  EXPECT_EQ(meta.GetCurrentUsedSize(), 8192u);
}

TEST(BlobfsDistributedFileTest,
     ReserveValidatesAllocationAndPreservesUnsyncedState) {
  auto meta = WritableMeta();
  meta.SetCurrentUsedSize(8192);
  auto latest = WritableMeta();
  const auto target = 9 * kBytesPerMB;
  latest.SetFileSize(target);
  latest.SetZkVersion(9);
  latest.SetWhichClient(4);
  latest.SetClusterList({11, 12});
  latest.SetActualPartition(2);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).IsCorruption());
  latest.SetClusterList({10, 11, 12, 13, 14, 15, 16, 17, 18});
  latest.SetActualPartition(2);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).IsCorruption());
  latest.SetWhichClient(meta.GetWhichClient());
  latest.SetActualPartition(3);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).IsCorruption());
  latest.SetWhichCopy(0);
  latest.SetActualPartition(2);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).IsCorruption());
  latest.SetWhichCopy(1);
  latest.SetActualPartition(2);
  latest.SetZkVersion(-1);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).IsCorruption());
  latest.SetZkVersion(9);
  EXPECT_EQ(meta.GetZkVersion(), 4);
  EXPECT_TRUE(MergeReservedBlobfsMeta(meta, latest, target + 1).IsCorruption());
  ASSERT_TRUE(MergeReservedBlobfsMeta(meta, latest, target).ok());
  EXPECT_EQ(meta.GetCurrentUsedSize(), 8192u);
  EXPECT_EQ(meta.GetWhichClient(), 3);
  EXPECT_EQ(meta.GetFileSize(), target);
  EXPECT_EQ(meta.GetClusterList(), latest.GetClusterList());
  EXPECT_EQ(meta.GetActualPartition(), 2);
  EXPECT_EQ(meta.GetZkVersion(), 9);
  EXPECT_TRUE(meta.IsDirty());
}

TEST(BlobfsDistributedFileTest, WritebackBarrierWaitsForBothMatchingGuards) {
  using namespace std::chrono_literals;
  BlobfsMetaWritebacks barrier;
  std::promise<void> waiting;
  std::future<void> drained;
  std::future<void> waited;
  std::future<void> other;
  {
    BlobfsMetaWritebacks::ScopedMetaWriteback outer(
        barrier, 1, CanonicalBlobfsBasename("/old/000123.log"));
    {
      BlobfsMetaWritebacks::ScopedMetaWriteback inner(barrier, 1, "000123.log");
      waited = std::async(std::launch::async, [&] {
        waiting.set_value();
        barrier.Wait(1, CanonicalBlobfsBasename("/new/000123.log"));
      });
      EXPECT_EQ(waiting.get_future().wait_for(2s), std::future_status::ready);
      EXPECT_EQ(waited.wait_for(10ms), std::future_status::timeout);
      drained = std::async(std::launch::async, [&] { barrier.Drain(1); });
      other = std::async(std::launch::async, [&] {
        barrier.Drain(2);
        barrier.Wait(2, "000123.log");
        barrier.Wait(1, "000124.log");
      });
      EXPECT_EQ(other.wait_for(2s), std::future_status::ready);
    }
    EXPECT_EQ(waited.wait_for(10ms), std::future_status::timeout);
    EXPECT_EQ(drained.wait_for(10ms), std::future_status::timeout);
  }
  EXPECT_EQ(drained.wait_for(2s), std::future_status::ready);
  EXPECT_EQ(waited.wait_for(2s), std::future_status::ready);
}

namespace {

struct WritableClient {
  leveldb::Status append_status;
  leveldb::Status put_status;
  int puts = 0;

  leveldb::Status AppendToFileAsync(BlobfsDistributedFileMeta&, uint64_t,
                                    const char*, my_signal::MySignal* signal) {
    if (append_status.ok()) signal->Notify();
    return append_status;
  }

  leveldb::Status AppendFromDmaBufferToFileAsync(
      BlobfsDistributedFileMeta& meta, uint64_t size, const char* data,
      my_signal::MySignal* signal) {
    return AppendToFileAsync(meta, size, data, signal);
  }

  leveldb::Status PutFileMeta(BlobfsDistributedFileMeta&) {
    ++puts;
    return put_status;
  }
};

struct ManifestClient : WritableClient {
  int appends = 0;
  std::string bytes;

  leveldb::Status AppendToFileAsync(BlobfsDistributedFileMeta& meta,
                                    uint64_t size, const char* data,
                                    my_signal::MySignal* signal) {
    ++appends;
    if (append_status.ok()) {
      bytes.append(data, size);
      meta.SetCurrentUsedSize(meta.GetCurrentUsedSize() + size);
      signal->Notify();
    }
    return append_status;
  }

  leveldb::Status PutFileMeta(BlobfsDistributedFileMeta& meta) {
    if (put_status.ok()) meta.SetClean();
    return WritableClient::PutFileMeta(meta);
  }
};

struct ReadOnlyClient : WritableClient {
  void ReadFromFileAsync(const BlobfsDistributedFileMeta&, uint64_t, size_t,
                         char**, char**, uint64_t*, my_signal::MySignal* signal,
                         std::atomic<bool>*) {
    ADD_FAILURE() << "unexpected read I/O";
    signal->Notify();
  }

  static void FreeDmaBuffer(char*&) {
    ADD_FAILURE() << "unexpected DMA buffer release";
  }
};

}  // namespace

TEST(BlobfsDistributedFileTest, BufferedSpdkManifestCombinesUntilSync) {
  ManifestClient client;
  leveldb::env_main::BufferedSpdkManifestFile file(WritableMeta(), &client);
  const auto initial = file.GetSize();
  std::string expected;
  for (const auto& part : {std::string(511, 'a'), std::string("\0b", 2),
                           std::string(1024 * 1024 + 1, 'c')}) {
    ASSERT_TRUE(file.Append(part).ok());
    ASSERT_TRUE(file.Flush().ok());
    expected += part;
    EXPECT_EQ(initial + expected.size(), file.GetSize());
    EXPECT_EQ(initial, file.GetBlobMeta()->GetCurrentUsedSize());
    EXPECT_EQ(0, client.appends);
    EXPECT_EQ(0, client.puts);
  }
  ASSERT_TRUE(file.Sync().ok());
  EXPECT_EQ(expected, client.bytes);
  EXPECT_EQ(1, client.puts);
  EXPECT_EQ(initial + expected.size(), file.GetSize());
  EXPECT_EQ(file.GetSize(), file.GetBlobMeta()->GetCurrentUsedSize());
  ASSERT_TRUE(file.Sync().ok());
  EXPECT_TRUE(file.Close().ok());
  EXPECT_EQ(1, client.appends);
  EXPECT_EQ(1, client.puts);
}

TEST(BlobfsDistributedFileTest, BufferedSpdkManifestDiscardsUncommittedBytes) {
  ManifestClient client;
  for (bool explicit_close : {true, false}) {
    leveldb::env_main::BufferedSpdkManifestFile file(WritableMeta(), &client);
    file.GetBlobMeta()->SetCurrentUsedSize(4097);
    ASSERT_TRUE(file.Append("discard").ok());
    if (explicit_close) {
      EXPECT_TRUE(file.Close().ok());
      EXPECT_TRUE(file.Close().ok());
      EXPECT_TRUE(file.Append("closed").IsIOError());
      EXPECT_TRUE(file.Flush().IsIOError());
      EXPECT_TRUE(file.Sync().IsIOError());
    }
  }
  EXPECT_EQ(0, client.appends);
  EXPECT_EQ(0, client.puts);
}

TEST(BlobfsDistributedFileTest, BufferedSpdkManifestSyncErrorIsSticky) {
  for (bool fail_append : {true, false}) {
    ManifestClient client;
    const auto error =
        leveldb::Status::IOError(fail_append ? "append" : "publish");
    (fail_append ? client.append_status : client.put_status) = error;
    {
      leveldb::env_main::BufferedSpdkManifestFile file(WritableMeta(), &client);
      ASSERT_TRUE(file.Append("pending").ok());
      ASSERT_EQ(error.ToString(), file.Sync().ToString());
      EXPECT_FALSE(file.GetBlobMeta()->HasCompleteBlobfsMeta());
      EXPECT_EQ(error.ToString(), file.Append("retry").ToString());
      EXPECT_EQ(error.ToString(), file.Flush().ToString());
      EXPECT_EQ(error.ToString(), file.Sync().ToString());
      EXPECT_EQ(error.ToString(), file.Close().ToString());
      EXPECT_EQ(error.ToString(), file.Close().ToString());
    }
    EXPECT_EQ(1, client.appends);
    EXPECT_EQ(fail_append ? 0 : 1, client.puts);
  }
}

TEST(BlobfsDistributedFileTest, WritableSyncAndCloseReportTheFirstError) {
  WritableClient client;
  client.put_status = leveldb::Status::IOError("sync failed");
  {
    leveldb::env_main::SpdkWritableFile file(WritableMeta(), &client);
    file.GetBlobMeta()->SetCurrentUsedSize(4097);
    EXPECT_EQ(file.Sync().ToString(), client.put_status.ToString());
    EXPECT_EQ(file.Append("x").ToString(), client.put_status.ToString());
    EXPECT_EQ(file.Close().ToString(), client.put_status.ToString());
    EXPECT_EQ(file.Close().ToString(), client.put_status.ToString());
    EXPECT_FALSE(file.GetBlobMeta()->HasCompleteBlobfsMeta());
  }
  EXPECT_EQ(client.puts, 1);

  client.put_status = leveldb::Status::OK();
  leveldb::env_main::SpdkWritableFile file(WritableMeta(), &client);
  file.GetBlobMeta()->SetCurrentUsedSize(4097);
  EXPECT_TRUE(file.Close().ok());
  EXPECT_TRUE(file.Close().ok());
  EXPECT_EQ(client.puts, 2);
}

TEST(BlobfsDistributedFileTest, SyncAppendExtentFailureIsSticky) {
  struct FailedExtentClient : WritableClient {
    leveldb::Status AppendToFileAsync(BlobfsDistributedFileMeta&, uint64_t,
                                      const char*,
                                      my_signal::MySignal* signal) {
      signal->RegisterSubSignal()->FailNotify();
      signal->Notify();
      return leveldb::Status::OK();
    }
  } client;
  leveldb::env_main::SpdkWritableFile file(WritableMeta(), &client);
  file.GetBlobMeta()->SetCurrentUsedSize(4097);
  const auto status = file.Append("x");
  ASSERT_TRUE(status.IsIOError());
  EXPECT_EQ(file.Sync().ToString(), status.ToString());
  EXPECT_EQ(file.Close().ToString(), status.ToString());
  EXPECT_EQ(client.puts, 0);
}

TEST(BlobfsDistributedFileTest, FailedExtentPreventsClosePublish) {
  WritableClient client;
  leveldb::env_main::SpdkWritableFile file(WritableMeta(), &client);
  file.GetBlobMeta()->SetCurrentUsedSize(4097);
  auto* append = file.RegisterSubSignal();
  append->RegisterSubSignal()->FailNotify();
  append->Notify();
  EXPECT_TRUE(file.Close().IsIOError());
  EXPECT_TRUE(file.Sync().IsIOError());
  EXPECT_EQ(client.puts, 0);
}

TEST(BlobfsDistributedFileTest,
     WritableAppendFailureCompletesSignalAndIsSticky) {
  WritableClient client;
  client.append_status =
      leveldb::Status::IOError("ReserveFilePb object replaced");
  leveldb::env_main::SpdkWritableFile file(WritableMeta(), &client);
  auto* signal = file.RegisterSubSignal();
  EXPECT_EQ(file.AppendFromDmaBufferAsync("x", signal).ToString(),
            client.append_status.ToString());
  EXPECT_TRUE(signal->WaitForMs(500));
  EXPECT_EQ(file.Append("x").ToString(), client.append_status.ToString());
  EXPECT_EQ(file.Sync().ToString(), client.append_status.ToString());
  EXPECT_EQ(file.Close().ToString(), client.append_status.ToString());
  EXPECT_EQ(client.puts, 0);
}

TEST(BlobfsDistributedFileTest, SequentialSkipSaturatesAtEof) {
  ReadOnlyClient client;
  auto meta = WritableMeta();
  meta.SetCurrentUsedSize(8);
  leveldb::env_main::SpdkSequentialFile file(std::move(meta), &client);
  ASSERT_TRUE(file.Skip(1).ok());
  char scratch;
  for (uint64_t n : {UINT64_MAX, uint64_t{1}}) {
    ASSERT_TRUE(file.Skip(n).ok());
    leveldb::Slice result("stale");
    ASSERT_TRUE(file.Read(1, &result, &scratch).ok());
    EXPECT_TRUE(result.empty());
  }
}

TEST(BlobfsDistributedFileTest, ReadOnlyDestructorsDoNotWriteMetadata) {
  ReadOnlyClient client;
  auto sequential_meta = WritableMeta();
  auto random_meta = WritableMeta();
  sequential_meta.SetCurrentUsedSize(8192);
  random_meta.SetCurrentUsedSize(8192);
  {
    leveldb::env_main::SpdkSequentialFile sequential(std::move(sequential_meta),
                                                     &client);
    leveldb::env_main::SpdkRandomAccessFile random(std::move(random_meta),
                                                   &client);
    EXPECT_EQ(random.GetSize(), 8192u);
  }
  EXPECT_EQ(client.puts, 0);
}

}  // namespace spdk_env

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
