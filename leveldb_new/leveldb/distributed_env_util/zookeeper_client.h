#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/zk_status.h"
#include "leveldb/status.h"
#include <zookeeper/zookeeper.h>

#include <map>
#include <set>
#include "leveldb/client_types.h"

namespace leveldb {
struct MainAuthorityRecord;

struct RoutingCheckpoint {
  uint64_t membership_epoch = 0;
  uint64_t routing_commit_version = 0;
  uint64_t last_generation = 0;
  uint64_t settled_prefix_window_id = 0;
  std::set<uint64_t> settled_window_ids;
  std::map<uint32_t, uint64_t> owner_max_issued_epoch;
  std::map<uint32_t, uint64_t> inherited_sequence_floor;
  std::vector<ShardRouteEntry> entries;

  bool IsWindowCovered(uint64_t id) const {
    return id <= settled_prefix_window_id || settled_window_ids.contains(id);
  }
  std::string Encode() const;
  Status Decode(const std::string& data);
};

struct RoutingCheckpointTracker : RoutingCheckpoint {
  void MarkWindowSettled(uint64_t id) {
    last_generation = std::max(last_generation, id);
    if (id <= settled_prefix_window_id) return;
    settled_window_ids.insert(id);
    while (settled_window_ids.erase(settled_prefix_window_id + 1)) {
      ++settled_prefix_window_id;
    }
  }
};
}  // namespace leveldb

namespace spdk_env {

inline constexpr char kMainAuthorityPath[] = "/elsm/main_authority";
inline constexpr char kIssuerPath[] = "/elsm/issuer_highwater";

struct ZkChildrenWatch {
  std::atomic<bool> fired{false};
  std::mutex mu;
  std::condition_variable cv;
};

struct ZkMultiOp {
  enum Type { kCheck, kCreate, kSet, kDelete };
  Type type;
  std::string path;
  int version = -1;
  std::string data;
};

enum class ZkRequestPriority { kForeground, kBackground, kCommitCritical };

class ZookeeperClient {
 private:
  struct Request;
  struct ChildrenRequest;
  struct MultiRequest;
  struct Connection;
  struct Session;

 public:
  using PendingRequest = std::shared_ptr<Request>;

  static constexpr int kZkRequestedTimeoutMs = 3000;
  static constexpr int kZkSuspendedWaitMs = 2000;
  static constexpr size_t kMaxInflightOps = 256;
  static constexpr size_t kForegroundReservedSlots = 64;
  static constexpr size_t kSealReservedSlots = 4;
  static constexpr size_t kStagingReservedSlots = 1;
  static constexpr size_t kMaxInflightBytes = 64 * 1024 * 1024;
  static constexpr size_t kSealReservedBytes = 64 * 1024;
  static constexpr size_t kStagingReservedBytes = 4 * 1024 * 1024;

  ZookeeperClient(std::string server_host, int receive_timeout);
  ~ZookeeperClient();
  ZookeeperClient(const ZookeeperClient&) = delete;
  ZookeeperClient& operator=(const ZookeeperClient&) = delete;

  leveldb::Status CreateNodeSync(
      const std::string& path, const char* data, int data_len,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status CreateEphemeralSync(
      const std::string& path, const std::string& data,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);

  leveldb::Status GetDataOfNodeAsync(
      const std::string& path, PendingRequest* pending,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status DeleteNodeAsync(
      const std::string& path, PendingRequest* pending,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  static leveldb::Status WaitForRequest(
      const PendingRequest& pending, BlobfsDistributedFileMeta* meta = nullptr);

  leveldb::Status GetNodeDataSync(const std::string& path, std::string* data);
  leveldb::Status GetNodeDataSyncWithStat(
      const std::string& path, std::string* data,
      int32_t* out_version = nullptr,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status SyncPath(
      const std::string& path,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status GetChildrenOfNodeSync(
      const std::string& path, std::vector<std::string>& children,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status GetChildrenWithStat(
      const std::string& path, std::vector<std::string>* children,
      int32_t* out_cversion,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status GetChildrenWithWatch(
      const std::string& path, std::vector<std::string>* children,
      ZkChildrenWatch* watch,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  ZkChildrenWatch& ChildrenWatch() { return children_watch_; }
  static void ChildrenWatchCallback(zhandle_t*, int, int, const char*, void*);

  leveldb::Status CreateNodeSyncWithStat(
      const std::string& path, const std::string& data, int32_t* out_version,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status SetNodeDataSyncWithVersion(
      const std::string& path, const std::vector<char>& data,
      int expected_version, int32_t* out_new_version,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status DeleteNodeSyncWithVersion(
      const std::string& path, int expected_version,
      ZkRequestPriority priority = ZkRequestPriority::kForeground);
  leveldb::Status MultiSync(
      const std::vector<ZkMultiOp>& ops,
      std::vector<int32_t>* out_versions = nullptr,
      ZkRequestPriority priority = ZkRequestPriority::kForeground,
      leveldb::Status* first_op_status = nullptr);

  leveldb::Status FencedMultiSyncWithVersion(
      const std::string& fence, int expected_version,
      std::vector<ZkMultiOp> ops, std::vector<int32_t>* versions = nullptr);
  leveldb::Status FencedMultiSync(const std::string& fence,
                                  std::vector<ZkMultiOp> ops,
                                  std::vector<int32_t>* versions = nullptr);
  leveldb::Status ReadRoutingCheckpoint(leveldb::RoutingCheckpoint* checkpoint,
                                        int32_t* version);
  leveldb::Status WriteRoutingCheckpoint(
      const leveldb::RoutingCheckpoint& checkpoint, int32_t authority_version,
      int32_t* version);
  leveldb::Status ReadMainAuthority(leveldb::MainAuthorityRecord* record,
                                    int32_t* version);
  leveldb::Status CreateMainAuthority(
      const leveldb::MainAuthorityRecord& record);
  leveldb::Status WriteMainAuthorityCas(
      const leveldb::MainAuthorityRecord& record, int32_t expected,
      int32_t* version);

  leveldb::Status RegisterMemberEphemeral(const std::string& node_id,
                                          const std::string& payload);
  leveldb::Status ListMembers(std::vector<std::string>* node_ids);
  leveldb::Status EnsureParentPaths(const std::vector<std::string>& paths);

  ZkSessionState SessionState() const;
  uint64_t SessionEpoch() const;
  int NegotiatedTimeoutMs() const;

 private:
  friend struct ZookeeperClientTestPeer;
  static void GlobalSessionWatcher(zhandle_t* zh, int type, int state,
                                   const char* path, void* ctx);
  void OnSessionEvent(zhandle_t* zh, Session* session, int state);
  void OpenHandle();
  void CloseHandle();
  void ReclaimHandleLoop();

  template <class Context, class SubmitFn, class... Args>
  leveldb::Status Submit(std::shared_ptr<Context>* pending, size_t bytes,
                         ZkRequestPriority priority, SubmitFn submit,
                         Args&&... args);

  leveldb::Status Create_(const std::string& full_path, const char* data,
                          int data_len, int flags, int32_t* out_version,
                          ZkRequestPriority priority);
  leveldb::Status Set_(const std::string& path, const char* data, size_t size,
                       int expected_version, int32_t* out_version,
                       ZkRequestPriority priority);
  leveldb::Status CreateParents_(const std::string& full_path);
  leveldb::Status Delete_(const std::string& path, int expected_version,
                          PendingRequest* pending, ZkRequestPriority priority);
  leveldb::Status GetChildren_(const std::string& path,
                               std::vector<std::string>* children,
                               int32_t* out_cversion, ZkChildrenWatch* watch,
                               ZkRequestPriority priority);

  const std::string server_host_;
  const int requested_timeout_ms_;
  const std::shared_ptr<Connection> connection_;
  ZkChildrenWatch children_watch_;
  std::thread reclaim_thread_;
};

}  // namespace spdk_env
