#pragma once

#include <memory>
#include <string_view>
#include "leveldb/client_types.h"
#include "leveldb/status.h"

namespace grpc {
class Channel;
}

namespace leveldb {

class ElsMClient {
 public:
  struct Config {
    std::vector<std::string> main_addrs;
    uint64_t session_ttl_ms = 10000;
    uint64_t keepalive_ms = 0;
    unsigned cq_threads = 2;
    unsigned channels_per_endpoint = 18;
    uint32_t max_inflight_writes_per_node = 8;
    bool enable_sampling = true;
  };
  using Rows = std::vector<std::pair<std::string, std::string>>;

  explicit ElsMClient(Config config);
  ~ElsMClient();
  ElsMClient(const ElsMClient&) = delete;
  ElsMClient& operator=(const ElsMClient&) = delete;
  Status Connect();
  Status GetRoutingTable(std::vector<ShardRouteEntry>* routes);
  void Close();

  Status Put(const WriteOptions&, Slice key, Slice value);
  Status Delete(const WriteOptions&, Slice key);
  Status Get(const ReadOptions&, Slice key, std::string* value);
  Status Scan(const ReadOptions&, Slice start, int len, Rows* out);
  static Status ScanReplicaSlot(const std::string& owner_addr, int slot,
                                const std::string& start_key,
                                bool include_start, uint32_t limit,
                                Rows* entries, bool* has_more,
                                std::string* next_key);
  Status Scan(const ReadOptions&, Slice start, int len,
              std::vector<std::string>* keys, std::vector<std::string>* values);
  const XzSnapshot* GetSnapshot();
  void ReleaseSnapshot(const XzSnapshot*);
  Status GetFromSnapshot(const XzSnapshot&, Slice key, std::string* value);
  Status ScanFromSnapshot(const XzSnapshot&, Slice start, int len, Rows* out);
  Status ScanFromSnapshot(const XzSnapshot&, Slice start, int len,
                          std::vector<std::string>* keys,
                          std::vector<std::string>* values);
  Status GetDbProperty(std::string_view name, std::string* value);
  Status SetReplicationBatchSize(int batch_size, bool post_failover);
  Status FlushPendingReplication(uint64_t timeout_ms);
  Status FlushActiveMemTables();

 private:
  friend class ElsMClientTest;
  struct TestRoutingState {
    uint64_t revision;
    long route_refs;
    long flight_refs;
  };
  TestRoutingState TEST_RoutingState() const;
  Status TEST_WaitForPointFlight(Slice key, uint64_t timeout_ms);
  using ChannelFactory =
      std::function<std::shared_ptr<grpc::Channel>(const std::string&)>;
  ElsMClient(Config, ChannelFactory);
  struct Impl;
  std::shared_ptr<Impl> impl_;
};

}  // namespace leveldb
