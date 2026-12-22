#include "client/elsm_client.h"

#include <grpcpp/grpcpp.h>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <latch>
#include <mutex>
#include <optional>
#include <set>
#include <tuple>
#include <thread>
#include "gtest/gtest.h"
#include "xzxz.grpc.pb.h"

namespace leveldb {
using namespace std::chrono_literals;

class ElsMClientTest : public testing::Test, public XzxzServiceTest::Service {
 protected:
  static auto State(const ElsMClient& client) {
    return client.TEST_RoutingState();
  }

  static Status WaitForPointFlight(ElsMClient& client, Slice key) {
    return client.TEST_WaitForPointFlight(key, 10);
  }

  void SetUp() override {
    grpc::ServerBuilder builder;
    builder.RegisterService(this);
    server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);
  }
  void TearDown() override { server->Shutdown(); }

  std::unique_ptr<ElsMClient> Client(std::string seeds = "main",
                                     grpc::Server* node8 = nullptr) {
    ElsMClient::Config config;
    config.main_addrs = {seeds};
    config.cq_threads = 1;
    config.channels_per_endpoint = 1;
    config.keepalive_ms = 50;
    return std::unique_ptr<ElsMClient>(
        new ElsMClient(config, [this, node8](const std::string& addr) {
          grpc::ChannelArguments args;
          args.SetInt(GRPC_ARG_ENABLE_RETRIES, 0);
          args.SetUserAgentPrefix(addr);
          return (addr == "8" && node8 ? node8 : server.get())
              ->InProcessChannel(args);
        }));
  }

  grpc::Status GetMainAuthority(grpc::ServerContext*,
                                const GetMainAuthorityArg* arg,
                                GetMainAuthorityReply* reply) override {
    EXPECT_TRUE(arg->wait_ready());
    if (dead_seed.exchange(false))
      return {grpc::StatusCode::UNAVAILABLE, "dead seed"};
    if (arg->has_wait_old_node_id()) {
      EXPECT_EQ(7u, arg->wait_old_node_id());
      EXPECT_EQ(107u, arg->wait_old_boot_inc());
      EXPECT_EQ(1u, arg->min_authority_epoch());
      ++discoveries;
    }
    reply->set_ready(true);
    reply->set_authority_epoch(replacement ? 2 : 1);
    reply->set_main_node_id(replacement ? replacement.load() : 7);
    reply->set_main_boot_inc(replacement ? 207 : 107);
    reply->set_main_rpc_endpoint(std::to_string(reply->main_node_id()));
    return grpc::Status::OK;
  }

  grpc::Status GetRoutingTable(grpc::ServerContext*,
                               const GetRoutingTableArg* arg,
                               GetRoutingTableReply* reply) override {
    if (arg->has_wait_route()) {
      EXPECT_FALSE(arg->has_wait_dead_node_id());
      EXPECT_FALSE(arg->has_wait_dead_boot_inc());
      reply->set_authority_epoch(replacement ? 2 : 1);
    }
    if (lost_route.exchange(false))
      return {grpc::StatusCode::UNAVAILABLE, "lost main"};
    if (arg->has_wait_dead_node_id() && replacement) {
      EXPECT_EQ(7u, arg->wait_dead_node_id());
      EXPECT_EQ(107u, arg->wait_dead_boot_inc());
      ++waits;
    } else if (arg->has_wait_dead_node_id()) {
      EXPECT_EQ(8u, arg->wait_dead_node_id());
      EXPECT_EQ(108u, arg->wait_dead_boot_inc());
      ++waits;
      membership = 2;
    }
    auto* table = reply->mutable_table();
    const int round = epoch;
    table->set_membership_epoch(replacement ? 3 : membership.load());
    table->set_routing_commit_version(round);
    for (int i = 0; i < 3; ++i) {
      auto* entry = table->add_entries();
      const unsigned node = i == 0 && replacement       ? replacement.load()
                            : i == 1 && membership == 2 ? 18
                                                        : 7 + i;
      entry->set_node_id(node);
      entry->set_boot_inc(i == 0 && replacement ? 207 : 100 + node);
      entry->set_rpc_endpoint(std::to_string(node));
      entry->set_shard_epoch(i == 2 ? 42 : round);
      entry->set_min_key_include(i == 0 ? "" : i == 1 ? "g" : "t");
      entry->set_max_key_not_include(i == 0 ? "g" : i == 1 ? "t" : "");
      if (i == 0 && handoff && membership == 1) {
        auto* h = entry->add_handoff_sources();
        h->set_source_node_id(8);
        h->set_source_boot_inc(108);
        h->set_old_shard_epoch(5);
        h->set_cutoff_seq(15);
        h->set_max_key_not_include("g");
      }
    }
    return grpc::Status::OK;
  }

  grpc::Status Put(grpc::ServerContext*, const PutArg* arg,
                   PutReply* reply) override {
    if (arg->key() == "blocked") {
      entered.count_down();
      resume.wait();
    }
    if (arg->key() == "ambiguous") {
      EXPECT_EQ(epoch.load(), arg->shard_epoch());
      ++ambiguous;
      return {grpc::StatusCode::UNAVAILABLE, "lost ack"};
    }
    const bool outside = arg->key() >= "t";
    if (arg->shard_epoch() != (outside ? 42 : epoch.load())) {
      if (outside)
        ++outside_rejections;
      else
        ++stale;
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    } else
      ++accepted;
    return grpc::Status::OK;
  }

  grpc::Status Delete(grpc::ServerContext*, const DeleteArg* arg,
                      DeleteReply*) override {
    EXPECT_EQ("ambiguous", arg->key());
    EXPECT_EQ(epoch.load(), arg->shard_epoch());
    ++deletes;
    return {grpc::StatusCode::UNAVAILABLE, "lost delete ack"};
  }

  grpc::Status Get(grpc::ServerContext*, const GetArg* arg,
                   GetReply* reply) override {
    ++gets;
    if (arg->key() == "broken")
      return {grpc::StatusCode::INTERNAL, "get transport failure"};
    if (arg->read_mode() == SHARD_READ_HISTORY) {
      EXPECT_EQ(15u, arg->snapshot_sequence_number());
      EXPECT_EQ(8u, arg->history_source_node_id());
      reply->set_value("history");
      reply->mutable_internal_record()->set_sequence_number(12);
    } else if (arg->has_snapshot_handle()) {
      EXPECT_EQ(107u, arg->snapshot_handle().id());
      reply->mutable_internal_record()->set_sequence_number(7);
      reply->set_value("captured");
    } else if (!arg->check_handoff_coverage()) {
      reply->set_value(std::to_string(arg->shard_epoch()));
    }
    return grpc::Status::OK;
  }

  grpc::Status OpenSession(grpc::ServerContext*, const OpenSessionArg* arg,
                           OpenSessionReply*) override {
    EXPECT_NE(0u, arg->session_id());
    ++opened;
    return grpc::Status::OK;
  }

  grpc::Status KeepAliveSession(grpc::ServerContext*,
                                const KeepAliveSessionArg*,
                                KeepAliveSessionReply*) override {
    if (!renewed.exchange(true)) heartbeat.set_value();
    return grpc::Status::OK;
  }

  grpc::Status CloseSession(grpc::ServerContext*, const CloseSessionArg*,
                            CloseSessionReply*) override {
    ++closed;
    return grpc::Status::OK;
  }

  grpc::Status GetSnapshot(grpc::ServerContext*, const GetSnapshotArg* arg,
                           GetSnapshotReply* reply) override {
    EXPECT_TRUE(arg->external_session());
    const auto pin =
        std::make_tuple(arg->session_id(), arg->capture_id(), arg->boot_inc());
    std::lock_guard lock(pin_mu);
    const bool rejected_pin =
        fail_phase == SNAPSHOT_PIN && arg->boot_inc() == 108;
    if (arg->phase() == SNAPSHOT_PIN) {
      if (rejected_pin) {
        reply->set_code(RPC_IO_ERROR);
        return grpc::Status::OK;
      }
      EXPECT_TRUE(pins.insert(pin).second);
      reply->mutable_snapshot_handle()->set_id(arg->boot_inc());
      ++pinned;
      if (lose_pin && arg->boot_inc() == 108)
        return {grpc::StatusCode::UNAVAILABLE, "lost pin"};
    } else if (arg->phase() == SNAPSHOT_CAPTURE) {
      EXPECT_EQ(3, pinned);
      reply->set_membership_epoch(arg->membership_epoch());
      reply->set_shard_epoch(arg->shard_epoch());
      reply->set_sequence_number(arg->boot_inc() - 80);
      reply->set_handoff_finished(finished && arg->boot_inc() == 107);
      ++captured;
    } else if (arg->phase() == SNAPSHOT_RETAIN) {
      EXPECT_EQ(3, captured);
      EXPECT_EQ(27u, arg->retain_through());
      ++retained;
    } else {
      EXPECT_EQ(SNAPSHOT_RELEASE, arg->phase());
      EXPECT_EQ(rejected_pin ? 0u : 1u, pins.erase(pin));
      if (rejected_pin || (lose_pin && arg->boot_inc() == 108)) {
        EXPECT_NE(0u, arg->capture_id());
        EXPECT_NE(0u, arg->session_id());
        EXPECT_FALSE(arg->has_snapshot_handle());
      } else {
        EXPECT_EQ(arg->boot_inc(), arg->snapshot_handle().id());
      }
      ++released;
    }
    if (arg->boot_inc() == 108 && arg->phase() == fail_phase)
      reply->set_code(RPC_IO_ERROR);
    return grpc::Status::OK;
  }

  grpc::Status RegisterIterator(grpc::ServerContext*,
                                const RegisterIteratorArg* arg,
                                RegisterIteratorReply* reply) override {
    EXPECT_TRUE(arg->external_session());
    reply->set_sequence(30);
    reply->mutable_iterator()->set_id(
        arg->read_mode() == SHARD_READ_HISTORY ? 2 : 1);
    return grpc::Status::OK;
  }

  grpc::Status Scan(grpc::ServerContext*, const ScanArg* arg,
                    ScanReply* reply) override {
    const bool source = arg->iterator().id() == 2;
    if (source && fail_history)
      return {grpc::StatusCode::UNAVAILABLE, "retired"};
    if (arg->return_internal_records()) {
      auto* row = reply->add_key_value_pair_list();
      row->set_key("a");
      row->mutable_internal_record()->set_deleted(!source);
      if (source) {
        row = reply->add_key_value_pair_list();
        row->set_key("b");
        row->set_value("old");
        row->mutable_internal_record()->set_sequence_number(10);
      } else {
        EXPECT_EQ(15u, arg->exclusive_sequence_floor());
        if (fail_history) {
          reply->set_has_more(true);
          *reply->mutable_iterator() = arg->iterator();
        }
      }
    } else {
      EXPECT_EQ("a", arg->key());
      reply->add_key_value_pair_list()->set_key("c");
    }
    return grpc::Status::OK;
  }

  grpc::Status UnregisterIterator(grpc::ServerContext*,
                                  const UnregisterIteratorArg*,
                                  UnregisterIteratorReply*) override {
    ++unregistered;
    return grpc::Status::OK;
  }

  grpc::Status GetDbProperty(grpc::ServerContext*, const GetDbPropertyArg* arg,
                             GetDbPropertyReply* reply) override {
    if (arg->name() == "batch")
      reply->set_value(std::to_string(normal) + "/" + std::to_string(post));
    else
      reply->set_code(RPC_NOT_FOUND);
    return grpc::Status::OK;
  }

  grpc::Status SetReplicationBatchSize(grpc::ServerContext*,
                                       const SetReplicationBatchSizeArg* arg,
                                       SetReplicationBatchSizeReply*) override {
    (arg->post_failover() ? post : normal) = arg->batch_size();
    return grpc::Status::OK;
  }

  grpc::Status FlushPendingReplication(
      grpc::ServerContext*, const FlushPendingReplicationArg* arg,
      FlushPendingReplicationReply* reply) override {
    if (arg->timeout_ms() == 0) {
      reply->set_code(RPC_ABORTED);
      reply->set_timed_out(true);
    } else if (arg->timeout_ms() == 1)
      reply->set_code(RPC_IO_ERROR);
    return grpc::Status::OK;
  }

  grpc::Status FlushActiveMemTables(grpc::ServerContext*,
                                    const FlushActiveMemTablesArg*,
                                    FlushActiveMemTablesReply* reply) override {
    if (fail_flush) {
      reply->set_code(RPC_ABORTED);
      reply->set_message("storage failover in progress");
    }
    return grpc::Status::OK;
  }

  std::unique_ptr<grpc::Server> server;
  std::mutex pin_mu;
  std::set<std::tuple<uint64_t, uint64_t, uint64_t>> pins;
  std::optional<SnapshotPhase> fail_phase;
  bool lose_pin = false, finished = false;
  std::atomic<int> gets{0}, deletes{0};
  std::atomic<bool> fail_flush{false};
  std::atomic<bool> lost_route{false}, dead_seed{false};
  std::atomic<int> replacement{0}, discoveries{0};
  std::atomic<int> epoch{1}, membership{1}, stale{0}, accepted{0},
      outside_rejections{0};
  std::atomic<int> ambiguous{0}, normal{0}, post{0}, waits{0}, unregistered{0};
  std::atomic<int> pinned{0}, captured{0}, retained{0}, released{0}, opened{0},
      closed{0};
  std::atomic<bool> renewed{false}, handoff{false}, fail_history{false};
  std::promise<void> heartbeat;
  std::latch entered{1}, resume{1};
};

TEST_F(ElsMClientTest, SameHostAndStandbyTakeover) {
  for (int target : {7, 23}) {
    SCOPED_TRACE(target);
    replacement = discoveries = waits = pinned = captured = ambiguous = 0;
    auto client = Client();
    const auto* snapshot = client->GetSnapshot();
    ASSERT_NE(nullptr, snapshot);
    replacement = target;
    lost_route = true;
    EXPECT_TRUE(client->Put({}, "ambiguous", "v").IsOutcomeUnknown());
    EXPECT_EQ(1, ambiguous);
    EXPECT_EQ(1, discoveries);
    EXPECT_EQ(1, waits);
    std::string value;
    EXPECT_TRUE(
        client->GetFromSnapshot(*snapshot, "a", &value).IsUnavailableView());
    client->ReleaseSnapshot(snapshot);
    ASSERT_TRUE(client->Put({}, "a", "v").ok());
    ASSERT_TRUE(client->Get({}, "a", &value).ok());
    dead_seed = true;
    auto fresh = Client("dead,8,9");
    ASSERT_TRUE(fresh->Connect().ok());
    ASSERT_TRUE(fresh->Get({}, "a", &value).ok());
    EXPECT_FALSE(dead_seed);
  }
}

TEST_F(ElsMClientTest, EqualRevisionsAndConcurrentLocalCutover) {
  auto a = Client();
  auto b = Client();
  ASSERT_TRUE(a->Connect().ok());
  epoch = 2;
  ASSERT_TRUE(b->Connect().ok());
  std::string value;
  ASSERT_TRUE(a->Get({}, "a", &value).ok());
  EXPECT_EQ("1", value);
  ASSERT_TRUE(b->Get({}, "a", &value).ok());
  EXPECT_EQ("2", value);
  epoch = 3;
  std::vector<std::thread> writers;
  for (int i = 0; i < 12; ++i) {
    writers.emplace_back([&, i] {
      auto& client = i % 2 ? a : b;
      for (int j = 0; j < 20; ++j) {
        EXPECT_TRUE(client->Put({}, j % 2 ? "a" : "z", "v").ok());
      }
    });
  }
  for (auto& thread : writers) thread.join();
  EXPECT_EQ(240, accepted);
  EXPECT_GE(stale, 2);
  EXPECT_EQ(0, outside_rejections);
  const auto put = a->Put({}, "ambiguous", "v");
  EXPECT_TRUE(put.IsOutcomeUnknown());
  EXPECT_NE(std::string::npos, put.ToString().find("lost ack"));
  EXPECT_EQ(1, ambiguous);
}

TEST_F(ElsMClientTest, TransportErrorsPreserveOutputAndNeverReplayDelete) {
  epoch = 7;
  auto client = Client();
  std::string value = "untouched";
  const auto get = client->Get({}, "broken", &value);
  EXPECT_TRUE(get.IsIOError());
  EXPECT_NE(std::string::npos, get.ToString().find("get transport failure"));
  EXPECT_EQ("untouched", value);
  const auto del = client->Delete({}, "ambiguous");
  EXPECT_TRUE(del.IsOutcomeUnknown());
  EXPECT_NE(std::string::npos, del.ToString().find("lost delete ack"));
  client->Close();
  EXPECT_TRUE(client->Delete({}, "ambiguous").IsAborted());
  EXPECT_EQ(1, deletes);
}

TEST_F(ElsMClientTest, CloseDrainsOneWorker) {
  auto client = Client();
  auto write = std::async(std::launch::async,
                          [&] { return client->Put({}, "blocked", "v"); });
  entered.wait();
  auto close = std::async(std::launch::async, [&] { client->Close(); });
  EXPECT_EQ(std::future_status::timeout, close.wait_for(10ms));
  resume.count_down();
  EXPECT_TRUE(write.get().ok());
  close.get();
  EXPECT_TRUE(client->Delete({}, "blocked").IsAborted());
}

TEST_F(ElsMClientTest, SnapshotBarrierSessionAndMembership) {
  auto client = Client();
  const auto* snapshot = client->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  EXPECT_EQ(3, retained);
  EXPECT_EQ(std::future_status::ready, heartbeat.get_future().wait_for(2s));
  std::string value;
  EXPECT_TRUE(client->GetFromSnapshot(*snapshot, "a", &value).ok());
  EXPECT_EQ("captured", value);
  EXPECT_TRUE(
      Client()->GetFromSnapshot(*snapshot, "a", &value).IsUnavailableView());
  membership = 2;
  ElsMClient::Rows rows{{"prefix", ""}};
  EXPECT_TRUE(
      client->ScanFromSnapshot(*snapshot, "a", 1, &rows).IsUnavailableView());
  EXPECT_EQ(1u, rows.size());
  EXPECT_TRUE(
      client->GetFromSnapshot(*snapshot, "a", &value).IsUnavailableView());
  EXPECT_EQ("captured", value);
  EXPECT_EQ(1, gets);
  client->ReleaseSnapshot(snapshot);
  EXPECT_EQ(3, released);
  client->Close();
  EXPECT_EQ(2, closed);
}

TEST_F(ElsMClientTest, ReleasesPinWhoseReplyWasLost) {
  lose_pin = true;
  auto client = Client();
  EXPECT_EQ(nullptr, client->GetSnapshot());
  EXPECT_EQ(3, pinned);
  EXPECT_EQ(0, captured);
  EXPECT_EQ(3, released);
  EXPECT_TRUE(pins.empty());
}

TEST_F(ElsMClientTest, RetiresAllPinsAfterPartialPhaseFailure) {
  auto client = Client();
  for (auto phase : {SNAPSHOT_PIN, SNAPSHOT_CAPTURE, SNAPSHOT_RETAIN}) {
    SCOPED_TRACE(phase);
    fail_phase = phase;
    pinned = captured = retained = released = 0;
    EXPECT_EQ(nullptr, client->GetSnapshot());
    EXPECT_EQ(phase == SNAPSHOT_PIN ? 2 : 3, pinned);
    EXPECT_EQ(phase == SNAPSHOT_PIN ? 0 : 3, captured);
    EXPECT_EQ(phase == SNAPSHOT_RETAIN ? 3 : 0, retained);
    EXPECT_EQ(3, released);
    EXPECT_TRUE(pins.empty());
  }
}

TEST_F(ElsMClientTest, SnapshotPrunesCompletedHandoffBeforeReading) {
  handoff = finished = true;
  auto client = Client();
  const auto* snapshot = client->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  EXPECT_TRUE(snapshot->routes.front().handoff_sources.empty());
  std::string value;
  EXPECT_TRUE(client->GetFromSnapshot(*snapshot, "b", &value).ok());
  EXPECT_EQ("captured", value);
  EXPECT_EQ(1, gets);
  client->ReleaseSnapshot(snapshot);
}

TEST_F(ElsMClientTest, HistoryTombstoneAndFailover) {
  handoff = true;
  auto client = Client();
  std::string value;
  ASSERT_TRUE(client->Get({}, "a", &value).ok());
  EXPECT_EQ("history", value);
  ElsMClient::Rows rows;
  ASSERT_TRUE(client->Scan({}, "a", 1, &rows).ok());
  EXPECT_EQ((ElsMClient::Rows{{"b", "old"}}), rows);
  fail_history = true;
  ASSERT_TRUE(client->Scan({}, "a", 1, &rows).ok());
  EXPECT_EQ((ElsMClient::Rows{{"b", "old"}, {"c", ""}}), rows);
  EXPECT_EQ(1, waits);
  EXPECT_EQ(1, unregistered);
}

class HandoffClientTest : public ElsMClientTest {
 protected:
  grpc::Status GetRoutingTable(grpc::ServerContext* ctx,
                               const GetRoutingTableArg* arg,
                               GetRoutingTableReply* reply) override {
    auto status = ElsMClientTest::GetRoutingTable(ctx, arg, reply);
    if (!status.ok()) return status;
    auto* table = reply->mutable_table();
    auto* first = table->mutable_entries(0);
    if (remigrated) {
      first->set_max_key_not_include("b");
      table->mutable_entries(1)->set_min_key_include("b");
    } else if (handoff && first->handoff_sources_size()) {
      auto* source = first->mutable_handoff_sources(0);
      source->set_min_key_include("b");
      if (two_sources) {
        source->set_max_key_not_include("d");
        auto* other = first->add_handoff_sources();
        other->set_source_node_id(9);
        other->set_source_boot_inc(109);
        other->set_old_shard_epoch(6);
        other->set_cutoff_seq(17);
        other->set_min_key_include("e");
        other->set_max_key_not_include("g");
      }
    }
    return status;
  }

  grpc::Status Get(grpc::ServerContext*, const GetArg* arg,
                   GetReply* reply) override {
    ++gets;
    return read(*arg, reply);
  }

  grpc::Status RegisterIterator(grpc::ServerContext*,
                                const RegisterIteratorArg* arg,
                                RegisterIteratorReply* reply) override {
    EXPECT_TRUE(arg->external_session());
    registrations.push_back(*arg);
    reply->set_sequence(30);
    reply->mutable_iterator()->set_id(registrations.size());
    return grpc::Status::OK;
  }

  grpc::Status Scan(grpc::ServerContext*, const ScanArg* arg,
                    ScanReply* reply) override {
    const auto& reg = registrations.at(arg->iterator().id() - 1);
    EXPECT_EQ(reg.min_key_include(), arg->key());
    EXPECT_EQ(reg.max_key_not_include(), arg->max_key_not_include());
    EXPECT_EQ(reg.exclusive_start(), arg->exclusive_start());
    EXPECT_EQ(reg.session_id(), arg->session_id());
    auto status = page(*arg, reply);
    if (reply->has_more()) *reply->mutable_iterator() = arg->iterator();
    return status;
  }

  grpc::Status UnregisterIterator(grpc::ServerContext*,
                                  const UnregisterIteratorArg* arg,
                                  UnregisterIteratorReply*) override {
    const auto& reg = registrations.at(arg->iterator().id() - 1);
    EXPECT_EQ(reg.session_id(), arg->session_id());
    EXPECT_EQ(reg.snapshot_handle().id(), arg->snapshot_handle().id());
    retired.push_back(arg->iterator().id());
    return grpc::Status::OK;
  }

  static void Row(ScanReply* reply, const std::string& key,
                  const std::string& value, uint64_t sequence,
                  bool deleted = false) {
    auto* row = reply->add_key_value_pair_list();
    row->set_key(key);
    row->set_value(value);
    row->mutable_internal_record()->set_sequence_number(sequence);
    row->mutable_internal_record()->set_deleted(deleted);
  }

  std::function<grpc::Status(const GetArg&, GetReply*)> read;
  std::function<grpc::Status(const ScanArg&, ScanReply*)> page;
  std::vector<RegisterIteratorArg> registrations;
  std::vector<uint64_t> retired;
  bool two_sources = false, remigrated = false;
};

TEST_F(HandoffClientTest, HistoricalReadRequiresUnrecoveredPreviousOwner) {
  handoff = true;
  bool covered = false;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.read_mode() == SHARD_READ_HISTORY) {
      EXPECT_EQ(8u, arg.history_source_node_id());
      reply->set_code(RPC_UNAVAILABLE_VIEW);
    } else {
      EXPECT_TRUE(arg.check_handoff_coverage());
      reply->set_handoff_covered(covered);
    }
    return grpc::Status::OK;
  };
  auto client = Client();
  std::string value = "untouched";
  EXPECT_TRUE(client->Get({}, "b", &value).IsUnavailableView());
  EXPECT_EQ("untouched", value);
  EXPECT_EQ(2, gets);
  covered = true;
  EXPECT_TRUE(client->Get({}, "b", &value).IsNotFound());
  EXPECT_TRUE(value.empty());
  EXPECT_EQ(3, gets);
}

TEST_F(HandoffClientTest, HistoricalReadRetriesNewOwnerAfterRetirement) {
  handoff = true;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.key() == "a") {
      EXPECT_FALSE(arg.check_handoff_coverage());
      reply->set_value("unmigrated");
    } else if (arg.read_mode() == SHARD_READ_HISTORY) {
      EXPECT_EQ(5u, arg.old_shard_epoch());
      EXPECT_EQ(15u, arg.cutoff_seq());
      EXPECT_EQ(10u, arg.snapshot_sequence_number());
      handoff = false;
      ++epoch;
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    } else if (handoff) {
      EXPECT_TRUE(arg.check_handoff_coverage());
    } else {
      EXPECT_EQ(2u, arg.shard_epoch());
      EXPECT_FALSE(arg.check_handoff_coverage());
      EXPECT_EQ(10u, arg.snapshot_sequence_number());
      reply->set_value("recovered");
    }
    return grpc::Status::OK;
  };
  auto client = Client();
  std::string value;
  ASSERT_TRUE(client->Get({}, "a", &value).ok());
  EXPECT_EQ("unmigrated", value);
  ASSERT_TRUE(client->Get({.snapshot_sequence_number = 10}, "b", &value).ok());
  EXPECT_EQ("recovered", value);
  EXPECT_EQ(4, gets);
  EXPECT_TRUE(client->Put({}, "b", "new").ok());
  EXPECT_EQ(1, accepted);
  EXPECT_EQ(0, stale);
}

TEST_F(HandoffClientTest, SecondSegmentFailureRollsBackAndRetriesAtCutover) {
  epoch = 7;
  page = [&](const ScanArg& arg, ScanReply* reply) -> grpc::Status {
    EXPECT_EQ(10u, arg.sequence());
    if (arg.key() == "a") {
      Row(reply, "a", membership == 1 ? "old" : "new", 8);
    } else {
      EXPECT_EQ("g", arg.key());
      if (membership == 1) return {grpc::StatusCode::UNAVAILABLE, "retired"};
      Row(reply, "h", "recovered", 9);
    }
    return grpc::Status::OK;
  };
  auto client = Client();
  std::vector<std::string> keys{"prefix"}, values{"first", "second"};
  ASSERT_TRUE(
      client->Scan({.snapshot_sequence_number = 10}, "a", 2, &keys, &values)
          .ok());
  EXPECT_EQ((std::vector<std::string>{"prefix", "a", "h"}), keys);
  EXPECT_EQ((std::vector<std::string>{"first", "second", "new", "recovered"}),
            values);
  EXPECT_EQ(1, waits);
  EXPECT_TRUE(retired.empty());
  ASSERT_EQ(4u, registrations.size());
  for (const auto& reg : registrations) {
    EXPECT_EQ(7u, reg.shard_epoch());
    EXPECT_EQ(SHARD_READ_LATEST, reg.read_mode());
    EXPECT_FALSE(reg.exclusive_start());
  }
}

TEST_F(HandoffClientTest, DirectScanReleasesSurvivingCursorAfterLostPage) {
  page = [](const ScanArg& arg, ScanReply* reply) -> grpc::Status {
    if (arg.key() == "g") return {grpc::StatusCode::INTERNAL, "lost page"};
    Row(reply, "a", "partial", 8);
    return grpc::Status::OK;
  };
  auto client = Client();
  std::vector<std::string> keys{"prefix"}, values{"first", "second"};
  auto status = client->Scan({}, "a", 2, &keys, &values);
  EXPECT_TRUE(status.IsIOError());
  EXPECT_NE(std::string::npos, status.ToString().find("lost page"));
  EXPECT_EQ((std::vector<std::string>{"prefix"}), keys);
  EXPECT_EQ((std::vector<std::string>{"first", "second"}), values);
  EXPECT_EQ((std::vector<uint64_t>{2}), retired);
}

TEST_F(HandoffClientTest, SnapshotScanReleasesSurvivorAndAllowsRecapture) {
  handoff = true;
  page = [&](const ScanArg& arg, ScanReply* reply) -> grpc::Status {
    if (arg.iterator().id() == 2) {
      membership = 2;
      return {grpc::StatusCode::UNAVAILABLE, "lost history"};
    }
    Row(reply, "b", "current", 19);
    reply->set_has_more(membership == 1);
    return grpc::Status::OK;
  };
  auto client = Client();
  const auto* snapshot = client->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  ElsMClient::Rows rows{{"prefix", ""}};
  EXPECT_TRUE(
      client->ScanFromSnapshot(*snapshot, "b", 1, &rows).IsUnavailableView());
  EXPECT_EQ((ElsMClient::Rows{{"prefix", ""}}), rows);
  EXPECT_EQ((std::vector<uint64_t>{1}), retired);
  client->ReleaseSnapshot(snapshot);
  EXPECT_TRUE(pins.empty());
  pinned = captured = 0;
  snapshot = client->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  EXPECT_EQ(18u, snapshot->routes[1].physical_node_id);
  EXPECT_TRUE(client->ScanFromSnapshot(*snapshot, "b", 1, &rows).ok());
  EXPECT_EQ((ElsMClient::Rows{{"prefix", ""}, {"b", "current"}}), rows);
  client->ReleaseSnapshot(snapshot);
}

TEST_F(HandoffClientTest, StaleHistoryResumesExclusivelyAfterTombstonePage) {
  handoff = true;
  int history_pages = 0;
  page = [&](const ScanArg& arg, ScanReply* reply) {
    if (arg.key() == "a") {
      Row(reply, "a", "first", 8);
    } else if (!handoff) {
      EXPECT_EQ("c", arg.key());
      EXPECT_TRUE(arg.exclusive_start());
      EXPECT_EQ((std::vector<uint64_t>{3}), retired);
      Row(reply, "d", "next", 22);
    } else if (arg.has_exclusive_sequence_floor()) {
      Row(reply, "c", "", 19, true);
    } else if (++history_pages == 1) {
      Row(reply, "c", "deleted", 10);
      reply->set_has_more(true);
    } else {
      handoff = false;
      ++epoch;
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    }
    return grpc::Status::OK;
  };
  auto client = Client();
  ElsMClient::Rows rows;
  ASSERT_TRUE(client->Scan({}, "a", 2, &rows).ok());
  EXPECT_EQ((ElsMClient::Rows{{"a", "first"}, {"d", "next"}}), rows);
  EXPECT_EQ(2, history_pages);
  ASSERT_EQ(4u, registrations.size());
  EXPECT_EQ(2u, registrations.back().shard_epoch());
}

TEST_F(HandoffClientTest, MergesOnlyIntersectingSourcesAcrossPages) {
  handoff = two_sources = true;
  int pages = 0, tail_pages = 0;
  page = [&](const ScanArg& arg, ScanReply* reply) {
    if (arg.key() == "c") {
      EXPECT_EQ("d", arg.max_key_not_include());
      if (arg.has_exclusive_sequence_floor()) {
        EXPECT_EQ(15u, arg.exclusive_sequence_floor());
        Row(reply, "c", "", 20, true);
        Row(reply, "ca", "new", 21);
      } else if (++pages == 1) {
        Row(reply, "c", "deleted", 10);
        Row(reply, "ca", "old", 11);
        reply->set_has_more(true);
      } else {
        Row(reply, "cb", "history", 12);
      }
    } else if (arg.key() == "d") {
      EXPECT_EQ("e", arg.max_key_not_include());
      EXPECT_FALSE(arg.return_internal_records());
      Row(reply, "d", "direct", 22);
    } else {
      EXPECT_EQ("e", arg.key());
      EXPECT_EQ("g", arg.max_key_not_include());
      if (arg.has_exclusive_sequence_floor()) {
        EXPECT_EQ(17u, arg.exclusive_sequence_floor());
        Row(reply, "e", "", 23, true);
      } else if (++tail_pages == 1) {
        Row(reply, "e", "deleted", 13);
        reply->set_has_more(true);
      } else {
        Row(reply, "f", "last", 14);
      }
    }
    return grpc::Status::OK;
  };
  auto client = Client();
  ElsMClient::Rows rows;
  ASSERT_TRUE(client->Scan({}, "c", 4, &rows).ok());
  EXPECT_EQ(
      (ElsMClient::Rows{
          {"ca", "new"}, {"cb", "history"}, {"d", "direct"}, {"f", "last"}}),
      rows);
  ASSERT_EQ(5u, registrations.size());
  EXPECT_EQ(8u, registrations[1].history_source_node_id());
  EXPECT_EQ(9u, registrations[4].history_source_node_id());
  EXPECT_EQ(2, pages);
  EXPECT_EQ(2, tail_pages);
  EXPECT_EQ(0, captured);
}

TEST_F(HandoffClientTest,
       CapturedHandoffSurvivesFinishCompactionAndRemigration) {
  handoff = true;
  auto client = Client();
  const auto* snapshot = client->GetSnapshot();
  ASSERT_NE(nullptr, snapshot);
  ASSERT_EQ(1u, snapshot->routes[0].handoff_sources.size());
  handoff = false;
  ++epoch;
  ASSERT_TRUE(client->Connect().ok());
  remigrated = true;
  ++epoch;
  read = [](const GetArg& arg, GetReply* reply) {
    if (!arg.has_snapshot_handle()) {
      EXPECT_EQ(3u, arg.shard_epoch());
      reply->set_value("remigrated");
    } else if (arg.read_mode() == SHARD_READ_HISTORY) {
      EXPECT_EQ(108u, arg.snapshot_handle().id());
      EXPECT_EQ(15u, arg.snapshot_sequence_number());
      EXPECT_EQ("b1002", arg.key());
      reply->mutable_internal_record()->set_sequence_number(10);
      reply->set_value("old-b1002");
    } else {
      EXPECT_EQ(107u, arg.snapshot_handle().id());
      EXPECT_EQ(1u, arg.shard_epoch());
      EXPECT_EQ(27u, arg.snapshot_sequence_number());
      if (arg.key() == "b1000")
        reply->mutable_internal_record()->set_deleted(true);
      if (arg.key() == "b1001") {
        reply->mutable_internal_record()->set_sequence_number(21);
        reply->set_value("captured-new");
      }
    }
    return grpc::Status::OK;
  };
  std::string value;
  ASSERT_TRUE(client->Connect().ok());
  ASSERT_TRUE(client->Get({}, "b1002", &value).ok());
  EXPECT_EQ("remigrated", value);
  ASSERT_TRUE(client->GetFromSnapshot(*snapshot, "b1002", &value).ok());
  EXPECT_EQ("old-b1002", value);
  ASSERT_TRUE(client->GetFromSnapshot(*snapshot, "b1001", &value).ok());
  EXPECT_EQ("captured-new", value);
  EXPECT_TRUE(client->GetFromSnapshot(*snapshot, "b1000", &value).IsNotFound());
  EXPECT_TRUE(value.empty());

  int next = 1000, pages = 0;
  page = [&](const ScanArg& arg, ScanReply* reply) {
    EXPECT_TRUE(arg.return_internal_records());
    if (arg.has_exclusive_sequence_floor()) {
      EXPECT_EQ(15u, arg.exclusive_sequence_floor());
      EXPECT_EQ(27u, arg.sequence());
      Row(reply, "b1000", "", 20, true);
      Row(reply, "b1001", "captured-new", 21);
    } else {
      EXPECT_EQ(15u, arg.sequence());
      if (++pages == 1) EXPECT_EQ(1024, arg.len());
      for (int i = 0; i < arg.len() && next < 2030; ++i, ++next) {
        const auto key = "b" + std::to_string(next);
        Row(reply, key, "old-" + key, 10);
      }
      reply->set_has_more(next < 2030);
    }
    return grpc::Status::OK;
  };
  ElsMClient::Rows rows;
  ASSERT_TRUE(client->ScanFromSnapshot(*snapshot, "b", 1029, &rows).ok());
  ASSERT_EQ(1029u, rows.size());
  for (int i = 0; i < 1029; ++i) {
    const auto key = "b" + std::to_string(1001 + i);
    EXPECT_EQ(key, rows[i].first);
    EXPECT_EQ(i == 0 ? "captured-new" : "old-" + key, rows[i].second);
  }
  ASSERT_EQ(2u, registrations.size());
  EXPECT_EQ(107u, registrations[0].snapshot_handle().id());
  EXPECT_EQ(108u, registrations[1].snapshot_handle().id());
  EXPECT_EQ(15u, registrations[1].snapshot_sequence_number());
  EXPECT_EQ(2, pages);
  client->ReleaseSnapshot(snapshot);
  EXPECT_TRUE(pins.empty());
}

TEST_F(ElsMClientTest, FlushActiveMemTables) {
  auto client = Client();
  ASSERT_TRUE(client->FlushActiveMemTables().ok());
  fail_flush = true;
  const auto status = client->FlushActiveMemTables();
  EXPECT_TRUE(status.IsAborted());
  EXPECT_EQ("storage failover in progress", status.message().ToString());
}

TEST_F(ElsMClientTest, IndependentControls) {
  auto client = Client();
  ASSERT_TRUE(client->SetReplicationBatchSize(9, false).ok());
  ASSERT_TRUE(client->SetReplicationBatchSize(3, true).ok());
  std::string value;
  EXPECT_TRUE(client->GetDbProperty("batch", &value).ok());
  EXPECT_EQ("9/3", value);
  EXPECT_TRUE(client->GetDbProperty("missing", &value).IsNotFound());
  EXPECT_TRUE(client->FlushPendingReplication(0).IsAborted());
  EXPECT_TRUE(client->FlushPendingReplication(1).IsIOError());
  EXPECT_TRUE(client->FlushPendingReplication(100).ok());
  EXPECT_EQ(0, opened);
  EXPECT_FALSE(renewed);
}

class RpcBarrier {
 public:
  void Block() {
    std::unique_lock lock(mu);
    ++arrivals;
    cv.notify_all();
    EXPECT_TRUE(cv.wait_for(lock, 5s, [&] { return open; }));
  }

  bool Wait(int count) {
    std::unique_lock lock(mu);
    return cv.wait_for(lock, 3s, [&] { return arrivals >= count; });
  }

  void Release() {
    std::lock_guard lock(mu);
    open = true;
    cv.notify_all();
  }

 private:
  std::mutex mu;
  std::condition_variable cv;
  int arrivals = 0;
  bool open = false;
};

class RoutingClientTest : public HandoffClientTest {
 protected:
  template <class Predicate>
  static bool Until(Predicate ready) {
    const auto limit = std::chrono::steady_clock::now() + 3s;
    while (!ready()) {
      if (std::chrono::steady_clock::now() >= limit) return false;
      std::this_thread::yield();
    }
    return true;
  }

  grpc::Status GetRoutingTable(grpc::ServerContext* ctx,
                               const GetRoutingTableArg* arg,
                               GetRoutingTableReply* reply) override {
    ++queries;
    auto status = HandoffClientTest::GetRoutingTable(ctx, arg, reply);
    if (!status.ok() || !route) return status;
    return route(ctx, *arg, reply);
  }

  std::future<Status> GetAsync(ElsMClient& client, std::string key) {
    return std::async(std::launch::async, [&, key] {
      std::string value = "untouched";
      auto status = client.Get({}, key, &value);
      EXPECT_EQ(status.ok() ? key : "untouched", value);
      return status;
    });
  }

  static grpc::Status RejectOld(const GetArg& arg, GetReply* reply) {
    if (arg.shard_epoch() == 1)
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    else
      reply->set_value(arg.key());
    return grpc::Status::OK;
  }

  class NodeEight : public XzxzServiceTest::Service {
   public:
    explicit NodeEight(RoutingClientTest& owner) : owner(owner) {}
    grpc::Status GetMainAuthority(grpc::ServerContext* ctx,
                                  const GetMainAuthorityArg* arg,
                                  GetMainAuthorityReply* reply) override {
      return owner.GetMainAuthority(ctx, arg, reply);
    }
    grpc::Status Put(grpc::ServerContext* ctx, const PutArg* arg,
                     PutReply* reply) override {
      ++puts;
      return owner.Put(ctx, arg, reply);
    }
    grpc::Status Delete(grpc::ServerContext* ctx, const DeleteArg* arg,
                        DeleteReply* reply) override {
      ++deletes;
      return owner.Delete(ctx, arg, reply);
    }
    RoutingClientTest& owner;
    std::atomic<int> puts{0}, deletes{0};
  };

  grpc::Status Put(grpc::ServerContext* ctx, const PutArg* arg,
                   PutReply* reply) override {
    if (arg->key() == "ambiguous") return ElsMClientTest::Put(ctx, arg, reply);
    return Write(arg->shard_epoch(), reply);
  }

  grpc::Status Delete(grpc::ServerContext* ctx, const DeleteArg* arg,
                      DeleteReply* reply) override {
    if (arg->key() == "ambiguous")
      return ElsMClientTest::Delete(ctx, arg, reply);
    return Write(arg->shard_epoch(), reply);
  }

  template <class Reply>
  grpc::Status Write(uint64_t sent, Reply* reply) {
    const int count = ++inflight;
    auto high = peak.load();
    while (count > high && !peak.compare_exchange_weak(high, count)) {
    }
    auto code = write(sent);
    --inflight;
    reply->set_code(code);
    if (code != RPC_OK && hint) hint(reply->mutable_routing_delta());
    return grpc::Status::OK;
  }

  void Writers(ElsMClient& client, int count,
               std::vector<std::future<Status>>& pending) {
    for (int i = 0; i < count; ++i) {
      pending.push_back(std::async(std::launch::async, [&, i] {
        return i % 2 ? client.Put({}, "b", "v") : client.Delete({}, "b");
      }));
    }
  }

  static void Seal(ShardRoutingDelta* delta, uint64_t generation = 31,
                   uint64_t target = 6) {
    delta->set_shard_epoch(1);
    delta->set_max_key_not_include("g");
    delta->set_responding_node_id(7);
    delta->set_responding_boot_inc(107);
    delta->set_target_generation(generation);
    delta->set_target_shard_epoch(target);
  }

  static void CheckWait(const GetRoutingTableArg& arg) {
    ASSERT_TRUE(arg.has_wait_route());
    const auto& wait = arg.wait_route();
    EXPECT_EQ(1u, wait.authority_epoch());
    EXPECT_EQ(1u, wait.membership_epoch());
    EXPECT_EQ(1u, wait.observed_routing_version());
    EXPECT_EQ(7u, wait.owner_node_id());
    EXPECT_EQ(107u, wait.owner_boot_inc());
    EXPECT_EQ(1u, wait.observed_shard_epoch());
  }

  void CheckWriteHandoff(bool cancel);

  std::atomic<int> queries{0}, inflight{0}, peak{0};
  std::function<void(ShardRoutingDelta*)> hint;
  std::function<grpc::Status(grpc::ServerContext*, const GetRoutingTableArg&,
                             GetRoutingTableReply*)>
      route;
  std::function<RpcErrorCode(uint64_t)> write;
};

TEST_F(RoutingClientTest, TwelveReadersShareOneInstallAndFollowerCanTimeOut) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  const auto before = State(*client).revision;
  ASSERT_TRUE(client->Connect().ok());
  EXPECT_EQ(before, State(*client).revision);
  queries = 0;
  epoch = 2;
  RpcBarrier rejected, query;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.shard_epoch() == 1) rejected.Block();
    return RejectOld(arg, reply);
  };
  route = [&](grpc::ServerContext* ctx, const GetRoutingTableArg& arg,
              GetRoutingTableReply*) {
    CheckWait(arg);
    EXPECT_EQ(2u, arg.wait_route().min_shard_epoch());
    EXPECT_FALSE(arg.wait_route().has_target_generation());
    EXPECT_LE(ctx->deadline(), std::chrono::system_clock::now() + 5100ms);
    query.Block();
    return grpc::Status::OK;
  };
  std::vector<std::future<Status>> readers;
  for (int i = 0; i < 12; ++i)
    readers.push_back(GetAsync(*client, "a" + std::to_string(i)));
  EXPECT_TRUE(rejected.Wait(12));
  rejected.Release();
  EXPECT_TRUE(query.Wait(1));
  EXPECT_TRUE(Until([&] { return State(*client).flight_refs == 13; }));
  EXPECT_TRUE(WaitForPointFlight(*client, "b").IsUnavailableView());
  EXPECT_EQ(before, State(*client).revision);
  query.Release();
  for (auto& reader : readers) EXPECT_TRUE(reader.get().ok());
  EXPECT_EQ(1, queries);
  EXPECT_EQ(24, gets);
  EXPECT_EQ(before + 1, State(*client).revision);
  EXPECT_EQ(0, State(*client).flight_refs);
}

TEST_F(RoutingClientTest, SealingPublishCoalescesPutDeleteAndLatestGet) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  queries = 0;
  RpcBarrier rejected, publish;
  hint = [](auto* delta) { Seal(delta); };
  write = [&](uint64_t sent) {
    if (sent == 1) {
      ++stale;
      rejected.Block();
      return RPC_SHARD_SEALING_NOT_APPLIED;
    }
    EXPECT_EQ(6u, sent);
    ++accepted;
    return RPC_OK;
  };
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.shard_epoch() == 1) {
      rejected.Block();
      reply->set_code(RPC_SHARD_SEALING_NOT_APPLIED);
      Seal(reply->mutable_routing_delta());
    } else {
      EXPECT_EQ(6u, arg.shard_epoch());
      reply->set_value(arg.key());
    }
    return grpc::Status::OK;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    CheckWait(arg);
    EXPECT_EQ(6u, arg.wait_route().min_shard_epoch());
    EXPECT_EQ(31u, arg.wait_route().target_generation());
    publish.Block();
    reply->mutable_table()->set_routing_commit_version(2);
    reply->mutable_table()->mutable_entries(0)->set_shard_epoch(6);
    return grpc::Status::OK;
  };
  std::vector<std::future<Status>> calls;
  Writers(*client, 8, calls);
  for (int i = 0; i < 4; ++i)
    calls.push_back(GetAsync(*client, "a" + std::to_string(i)));
  EXPECT_TRUE(rejected.Wait(12));
  rejected.Release();
  EXPECT_TRUE(publish.Wait(1));
  EXPECT_TRUE(Until([&] { return State(*client).flight_refs == 13; }));
  EXPECT_EQ(0, inflight);
  EXPECT_EQ(0, accepted);
  EXPECT_EQ(4, gets);
  publish.Release();
  for (auto& call : calls) EXPECT_TRUE(call.get().ok());
  EXPECT_EQ(8, stale);
  EXPECT_EQ(8, accepted);
  EXPECT_EQ(8, gets);
  EXPECT_EQ(1, queries);
  EXPECT_EQ(2u, State(*client).revision);
  testing::internal::CaptureStdout();
  client->Close();
  const auto stalls = testing::internal::GetCapturedStdout();
  EXPECT_NE(std::string::npos, stalls.find("from_ver=1 to_ver=2 write_ops=8 "));
  EXPECT_NE(std::string::npos, stalls.find(" read_ops=4 "));
  EXPECT_EQ(std::string::npos, stalls.find("_refresh_us=0 "));
}

TEST_F(RoutingClientTest, MalformedSealingCannotAuthorizeReplay) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  write = [&](uint64_t) {
    ++stale;
    return RPC_SHARD_SEALING_NOT_APPLIED;
  };
  read = [&](const GetArg&, GetReply* reply) {
    reply->set_code(RPC_SHARD_SEALING_NOT_APPLIED);
    Seal(reply->mutable_routing_delta(), 0);
    return grpc::Status::OK;
  };
  route = [](grpc::ServerContext*, const GetRoutingTableArg&,
             GetRoutingTableReply*) {
    return grpc::Status(grpc::StatusCode::INTERNAL, "unexpected replay");
  };
  for (int i = 0; i < 11; ++i) {
    SCOPED_TRACE(i);
    if (i)
      hint = [i](ShardRoutingDelta* delta) {
        Seal(delta);
        switch (i) {
          case 1:
            delta->clear_responding_node_id();
            break;
          case 2:
            delta->clear_responding_boot_inc();
            break;
          case 3:
            delta->clear_target_generation();
            break;
          case 4:
            delta->clear_target_shard_epoch();
            break;
          case 5:
            delta->set_responding_node_id(8);
            break;
          case 6:
            delta->set_responding_boot_inc(207);
            break;
          case 7:
            delta->set_target_generation(0);
            break;
          case 8:
            delta->set_target_shard_epoch(1);
            break;
          case 9:
            delta->set_shard_epoch(2);
            break;
          case 10:
            delta->set_max_key_not_include("a");
            break;
        }
      };
    EXPECT_TRUE(client->Put({}, "b", "v").IsOutcomeUnknown());
    EXPECT_EQ(i + 1, stale);
    EXPECT_EQ(1, queries);
  }
  hint = {};
  EXPECT_TRUE(client->Delete({}, "b").IsOutcomeUnknown());
  std::string value = "unchanged";
  EXPECT_TRUE(client->Get({}, "b", &value).IsOutcomeUnknown());
  EXPECT_EQ("unchanged", value);
  EXPECT_EQ(12, stale);
  EXPECT_EQ(1, gets);
  EXPECT_EQ(1, queries);
}

TEST_F(RoutingClientTest, CancellationIsScopedToGenerationAndTarget) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  queries = 0;
  RpcBarrier pending;
  std::atomic<bool> cancelled{false};
  read = [&](const GetArg& arg, GetReply* reply) {
    EXPECT_EQ(1u, arg.shard_epoch());
    if (!cancelled) {
      reply->set_code(RPC_SHARD_SEALING_NOT_APPLIED);
      Seal(reply->mutable_routing_delta(), arg.key() == "a" ? 31 : 32,
           arg.key() == "c" ? 7 : 6);
    } else
      reply->set_value(arg.key());
    return grpc::Status::OK;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    CheckWait(arg);
    const auto& wait = arg.wait_route();
    pending.Block();
    reply->set_cancelled_generation(
        wait.min_shard_epoch() == 7 ? 31 : wait.target_generation());
    return grpc::Status::OK;
  };
  auto a = GetAsync(*client, "a");
  auto b = GetAsync(*client, "b");
  auto c = GetAsync(*client, "c");
  EXPECT_TRUE(pending.Wait(3));
  cancelled = true;
  pending.Release();
  EXPECT_TRUE(a.get().ok());
  EXPECT_TRUE(b.get().ok());
  EXPECT_TRUE(c.get().IsCorruption());
  EXPECT_EQ(5, gets);
  EXPECT_EQ(3, queries);
  EXPECT_EQ(1u, State(*client).revision);
}

TEST_F(RoutingClientTest, LateCancelCannotRollBackPublishedRoute) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  RpcBarrier pending;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (gets == 1) {
      reply->set_code(RPC_SHARD_SEALING_NOT_APPLIED);
      Seal(reply->mutable_routing_delta());
    } else {
      EXPECT_EQ(9u, arg.shard_epoch());
      reply->set_value(arg.key());
    }
    return grpc::Status::OK;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    if (arg.has_wait_route()) {
      pending.Block();
      reply->set_cancelled_generation(31);
    }
    return grpc::Status::OK;
  };
  auto call = GetAsync(*client, "a");
  EXPECT_TRUE(pending.Wait(1));
  epoch = 9;
  EXPECT_TRUE(client->Connect().ok());
  pending.Release();
  EXPECT_TRUE(call.get().ok());
  EXPECT_EQ(2u, State(*client).revision);
  EXPECT_EQ(2, gets);
}

TEST_F(RoutingClientTest, ZeroEpochAndVersionArePresentAndMaxEpochCannotWrap) {
  auto client = Client();
  epoch = 0;
  ASSERT_TRUE(client->Connect().ok());
  write = [&](uint64_t sent) {
    ++stale;
    EXPECT_EQ(stale == 1 ? 0u : UINT64_MAX, sent);
    return RPC_STALE_SHARD_EPOCH;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    const auto& wait = arg.wait_route();
    EXPECT_TRUE(wait.has_observed_shard_epoch());
    EXPECT_EQ(0u, wait.observed_shard_epoch());
    EXPECT_TRUE(wait.has_observed_routing_version());
    EXPECT_EQ(0u, wait.observed_routing_version());
    EXPECT_EQ(1u, wait.min_shard_epoch());
    reply->mutable_table()->mutable_entries(0)->set_shard_epoch(UINT64_MAX);
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Put({}, "b", "v").IsCorruption());
  EXPECT_EQ(2, stale);
  EXPECT_EQ(2, queries);
}

TEST_F(RoutingClientTest, ConflictingSameEpochRangeChecksMainWithoutReplaying) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  write = [&](uint64_t) {
    ++stale;
    return RPC_STALE_SHARD_EPOCH;
  };
  hint = [](auto* delta) {
    delta->set_responding_node_id(7);
    delta->set_responding_boot_inc(107);
    delta->set_shard_epoch(1);
    delta->set_max_key_not_include("a");
  };
  route = [](grpc::ServerContext*, const GetRoutingTableArg& arg,
             GetRoutingTableReply*) {
    EXPECT_FALSE(arg.has_wait_route());
    EXPECT_FALSE(arg.has_wait_dead_node_id());
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Delete({}, "b").IsCorruption());
  EXPECT_EQ(1, stale);
  EXPECT_EQ(2, queries);
}

TEST_F(RoutingClientTest,
       StaleHintWaitsForMainCommitAcrossDeadlineAndIntermediateEpoch) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  queries = 0;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.shard_epoch() == 1) {
      reply->set_code(RPC_STALE_SHARD_EPOCH);
      auto* delta = reply->mutable_routing_delta();
      delta->set_shard_epoch(12);
      delta->set_responding_node_id(7);
      delta->set_responding_boot_inc(107);
    } else {
      EXPECT_EQ(12u, arg.shard_epoch());
      reply->set_value(arg.key());
    }
    return grpc::Status::OK;
  };
  route = [&](grpc::ServerContext* ctx, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    CheckWait(arg);
    EXPECT_LE(ctx->deadline(), std::chrono::system_clock::now() + 5100ms);
    EXPECT_EQ(12u, arg.wait_route().min_shard_epoch());
    EXPECT_FALSE(arg.wait_route().has_target_generation());
    EXPECT_EQ(1, gets);
    if (queries == 1)
      return grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "wait");
    auto* table = reply->mutable_table();
    if (queries > 5)
      return grpc::Status(grpc::StatusCode::INTERNAL, "too many queries");
    table->set_routing_commit_version(queries - 1);
    if (queries >= 4)
      table->mutable_entries(0)->set_shard_epoch(queries == 4 ? 11 : 12);
    return grpc::Status::OK;
  };
  EXPECT_TRUE(GetAsync(*client, "a").get().ok());
  EXPECT_EQ(5, queries);
  EXPECT_EQ(4u, State(*client).revision);
  EXPECT_EQ(2, gets);
  EXPECT_EQ(0, discoveries);
  EXPECT_EQ(0, waits);
}

TEST_F(RoutingClientTest, MismatchedResponderRefreshesFullTableBeforeWaiting) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  queries = 0;
  write = [&](uint64_t sent) {
    if (++stale == 1) return RPC_STALE_SHARD_EPOCH;
    EXPECT_EQ(2u, sent);
    return RPC_OK;
  };
  hint = [](auto* delta) {
    delta->set_responding_node_id(7);
    delta->set_responding_boot_inc(207);
    delta->set_shard_epoch(99);
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    EXPECT_FALSE(arg.has_wait_dead_node_id());
    if (queries == 1)
      EXPECT_FALSE(arg.has_wait_route());
    else {
      CheckWait(arg);
      EXPECT_EQ(2u, arg.wait_route().min_shard_epoch());
      reply->mutable_table()->mutable_entries(0)->set_shard_epoch(2);
    }
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Delete({}, "b").ok());
  EXPECT_EQ(2, queries);
  EXPECT_EQ(2, stale);
}

TEST_F(RoutingClientTest,
       ChangedAuthorityDropsSealingWaitAndDiscoversReplacement) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  queries = 0;
  hint = [](auto* delta) { Seal(delta); };
  write = [&](uint64_t sent) {
    if (++stale == 1) return RPC_SHARD_SEALING_NOT_APPLIED;
    EXPECT_EQ(2u, sent);
    return RPC_OK;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    EXPECT_FALSE(arg.has_wait_dead_node_id());
    if (queries == 1) {
      CheckWait(arg);
      EXPECT_EQ(31u, arg.wait_route().target_generation());
      replacement = 23;
      epoch = 2;
      reply->clear_table();
      reply->set_status(Status::UnavailableView("changed").Encode());
      reply->set_authority_epoch(2);
    } else
      EXPECT_FALSE(arg.has_wait_route());
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Put({}, "b", "v").ok());
  EXPECT_EQ(1, discoveries);
  EXPECT_EQ(0, waits);
  EXPECT_EQ(2, queries);
  EXPECT_EQ(2, stale);
}

TEST_F(RoutingClientTest, IndependentClientsOwnersHistoryAndDeadWait) {
  handoff = two_sources = true;
  auto first = Client();
  auto second = Client();
  ASSERT_TRUE(first->Connect().ok());
  ASSERT_TRUE(second->Connect().ok());
  queries = 0;
  RpcBarrier pending;
  handoff = false;
  epoch = 2;
  read = [&](const GetArg& arg, GetReply* reply) -> grpc::Status {
    if (arg.read_mode() == SHARD_READ_HISTORY)
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    else if (arg.key() == "k" && arg.shard_epoch() == 1)
      return {grpc::StatusCode::UNAVAILABLE, "lost owner"};
    else if (!arg.check_handoff_coverage())
      return RejectOld(arg, reply);
    return grpc::Status::OK;
  };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg&,
              GetRoutingTableReply*) {
    pending.Block();
    return grpc::Status::OK;
  };
  std::vector<std::future<Status>> readers;
  for (auto key : {"a", "b", "e", "h"})
    readers.push_back(GetAsync(*first, key));
  readers.push_back(GetAsync(*second, "a"));
  EXPECT_TRUE(pending.Wait(5));
  readers.push_back(GetAsync(*first, "k"));
  EXPECT_TRUE(pending.Wait(6));
  pending.Release();
  for (auto& reader : readers) EXPECT_TRUE(reader.get().ok());
  EXPECT_EQ(6, queries);
  EXPECT_EQ(1, waits);
}

TEST_F(RoutingClientTest, SameEpochRetirementRejectsConflictsAndLateSources) {
  handoff = true;
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  const auto before = State(*client).revision;
  route = [](grpc::ServerContext*, const GetRoutingTableArg&,
             GetRoutingTableReply* reply) {
    auto* table = reply->mutable_table();
    table->mutable_entries(0)->mutable_handoff_sources(0)->set_cutoff_seq(16);
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Connect().IsCorruption());
  route = [](grpc::ServerContext*, const GetRoutingTableArg&,
             GetRoutingTableReply* reply) {
    auto* table = reply->mutable_table();
    table->mutable_entries(1)->set_max_key_not_include("u");
    table->mutable_entries(2)->set_min_key_include("u");
    return grpc::Status::OK;
  };
  EXPECT_TRUE(client->Connect().IsCorruption());
  EXPECT_EQ(before, State(*client).revision);
  EXPECT_EQ(0, discoveries);
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply*) {
    CheckWait(arg);
    EXPECT_FALSE(arg.wait_route().has_target_generation());
    EXPECT_TRUE(arg.wait_route().has_retired_source());
    const auto& source = arg.wait_route().retired_source();
    EXPECT_EQ(8u, source.source_node_id());
    EXPECT_EQ(108u, source.source_boot_inc());
    EXPECT_EQ(5u, source.old_shard_epoch());
    EXPECT_EQ("b", source.min_key_include());
    EXPECT_EQ("g", source.max_key_not_include());
    EXPECT_EQ(15u, source.cutoff_seq());
    return grpc::Status::OK;
  };
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.read_mode() == SHARD_READ_HISTORY) {
      handoff = false;
      reply->set_code(RPC_STALE_SHARD_EPOCH);
    } else if (!arg.check_handoff_coverage())
      reply->set_value(arg.key());
    return grpc::Status::OK;
  };
  EXPECT_TRUE(GetAsync(*client, "b").get().ok());
  EXPECT_EQ(3, gets);
  route = {};
  handoff = true;
  std::vector<ShardRouteEntry> entries;
  ASSERT_TRUE(client->GetRoutingTable(&entries).ok());
  EXPECT_TRUE(entries.front().handoff_sources.empty());
  EXPECT_EQ(before + 1, State(*client).revision);
}

TEST_F(RoutingClientTest, LeaderFailureWakesFollowersWithoutDiscoveringMain) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  read = RejectOld;
  RpcBarrier query;
  route = [&](grpc::ServerContext*, const GetRoutingTableArg&,
              GetRoutingTableReply*) {
    query.Block();
    return grpc::Status(grpc::StatusCode::INTERNAL, "route error");
  };
  auto a = GetAsync(*client, "a");
  EXPECT_TRUE(query.Wait(1));
  auto b = GetAsync(*client, "b");
  EXPECT_TRUE(Until([&] { return State(*client).flight_refs == 3; }));
  query.Release();
  EXPECT_TRUE(a.get().IsIOError());
  EXPECT_TRUE(b.get().IsIOError());
  EXPECT_EQ(2, queries);
  EXPECT_EQ(0, discoveries);
  EXPECT_EQ(0, State(*client).flight_refs);
  route = {};
  epoch = 2;
  EXPECT_TRUE(GetAsync(*client, "a").get().ok());
}

TEST_F(RoutingClientTest, StaleRefreshRediscoversMainWithoutDeadWait) {
  read = RejectOld;
  for (int target : {7, 23}) {
    replacement = 0;
    epoch = 1;
    auto client = Client();
    ASSERT_TRUE(client->Connect().ok());
    replacement = target;
    epoch = 2;
    lost_route = target == 23;
    EXPECT_TRUE(GetAsync(*client, "a").get().ok());
    EXPECT_EQ(2, State(*client).revision);
  }
  EXPECT_EQ(2, discoveries);
  EXPECT_EQ(0, waits);
}

TEST_F(RoutingClientTest, ReplacementSatisfiesFollowerBeforeOldLeaderReturns) {
  read = RejectOld;
  for (int target : {7, 23}) {
    replacement = 0;
    epoch = 1;
    auto client = Client();
    ASSERT_TRUE(client->Connect().ok());
    queries = 0;
    RpcBarrier old;
    route = [&](grpc::ServerContext*, const GetRoutingTableArg&,
                GetRoutingTableReply*) {
      if (queries == 1) {
        old.Block();
        if (target == 7)
          return grpc::Status(grpc::StatusCode::INTERNAL, "old leader");
      }
      return grpc::Status::OK;
    };
    auto a = GetAsync(*client, "a");
    EXPECT_TRUE(old.Wait(1));
    auto b = GetAsync(*client, "b");
    EXPECT_TRUE(Until([&] { return State(*client).flight_refs == 3; }));
    replacement = target;
    epoch = 2;
    EXPECT_TRUE(client->Connect().ok());
    EXPECT_EQ(std::future_status::ready, b.wait_for(2s));
    old.Release();
    EXPECT_TRUE(a.get().ok());
    EXPECT_TRUE(b.get().ok());
    EXPECT_EQ(2, State(*client).revision);
    route = {};
  }
  EXPECT_EQ(2, discoveries);
}

TEST_F(RoutingClientTest, CloseCancelsQueryAndRejectsLateRegistration) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  RpcBarrier query, late;
  std::promise<void> finished_query;
  read = [&](const GetArg& arg, GetReply* reply) {
    if (arg.key() == "h") late.Block();
    return RejectOld(arg, reply);
  };
  route = [&](grpc::ServerContext* ctx, const GetRoutingTableArg&,
              GetRoutingTableReply*) {
    query.Block();
    EXPECT_TRUE(ctx->IsCancelled());
    finished_query.set_value();
    return grpc::Status::OK;
  };
  auto a = GetAsync(*client, "a");
  EXPECT_TRUE(query.Wait(1));
  auto b = GetAsync(*client, "b");
  EXPECT_TRUE(Until([&] { return State(*client).flight_refs == 3; }));
  auto c = GetAsync(*client, "h");
  EXPECT_TRUE(late.Wait(1));
  auto closing = std::async(std::launch::async, [&] { client->Close(); });
  EXPECT_EQ(std::future_status::ready, b.wait_for(2s));
  EXPECT_EQ(std::future_status::ready, a.wait_for(2s));
  query.Release();
  late.Release();
  EXPECT_TRUE(a.get().IsAborted());
  EXPECT_TRUE(b.get().IsAborted());
  EXPECT_TRUE(c.get().IsAborted());
  closing.get();
  EXPECT_EQ(std::future_status::ready,
            finished_query.get_future().wait_for(2s));
  EXPECT_TRUE(client->Connect().IsAborted());
  EXPECT_EQ(2, queries);
}

void RoutingClientTest::CheckWriteHandoff(bool cancel) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  EXPECT_TRUE(client->Put({}, "ambiguous", "v").IsOutcomeUnknown());
  EXPECT_TRUE(client->Delete({}, "ambiguous").IsOutcomeUnknown());
  EXPECT_EQ(1, ambiguous);
  EXPECT_EQ(1, deletes);
  RpcBarrier old, query, refill;
  queries = 0;
  std::atomic<bool> decided{false};
  if (cancel) hint = [](auto* delta) { Seal(delta); };
  route = [&](grpc::ServerContext*, const GetRoutingTableArg& arg,
              GetRoutingTableReply* reply) {
    CheckWait(arg);
    EXPECT_EQ(cancel ? 6u : 2u, arg.wait_route().min_shard_epoch());
    if (cancel) {
      EXPECT_EQ(31u, arg.wait_route().target_generation());
      reply->set_cancelled_generation(31);
    }
    query.Block();
    return grpc::Status::OK;
  };
  write = [&](uint64_t sent) {
    if (sent == 1 && !decided) {
      ++stale;
      old.Block();
      return cancel ? RPC_SHARD_SEALING_NOT_APPLIED : RPC_STALE_SHARD_EPOCH;
    }
    EXPECT_EQ(cancel ? 1 : 2, sent);
    ++accepted;
    refill.Block();
    return RPC_OK;
  };
  constexpr int kPermits = 8;
  constexpr int kQueued = 4;
  constexpr int kTotal = kPermits + kQueued;
  const auto refs = State(*client).route_refs;
  std::vector<std::future<Status>> writers;
  Writers(*client, kPermits, writers);
  EXPECT_TRUE(old.Wait(kPermits));
  Writers(*client, kQueued, writers);
  EXPECT_TRUE(
      Until([&] { return State(*client).route_refs == refs + kTotal; }));
  EXPECT_EQ(std::future_status::timeout, writers.back().wait_for(20ms));
  if (!cancel) epoch = 2;
  old.Release();
  EXPECT_TRUE(query.Wait(1));
  EXPECT_TRUE(Until([&] { return State(*client).flight_refs == kTotal + 1; }));
  EXPECT_EQ(kPermits, stale);
  EXPECT_EQ(0, inflight);
  decided = true;
  query.Release();
  EXPECT_TRUE(refill.Wait(kPermits));
  refill.Release();
  for (auto& writer : writers) EXPECT_TRUE(writer.get().ok());
  EXPECT_EQ(kPermits, peak);
  EXPECT_EQ(kTotal, accepted);
  EXPECT_EQ(1, queries);
  EXPECT_EQ(cancel ? 1u : 2u, State(*client).revision);
  testing::internal::CaptureStdout();
  client->Close();
  const auto stalls = testing::internal::GetCapturedStdout();
  EXPECT_NE(std::string::npos,
            stalls.find(cancel ? "from_ver=1 to_ver=1 write_ops=12 "
                               : "from_ver=1 to_ver=2 write_ops=12 "));
}

TEST_F(RoutingClientTest,
       QueuedWritesJoinBeforePermitHandoffAndReturnAllEight) {
  CheckWriteHandoff(false);
}

TEST_F(RoutingClientTest,
       SealingCancelReusesOldEpochAndReturnsAllEightPermits) {
  CheckWriteHandoff(true);
}

TEST_F(RoutingClientTest, QueuedWritesReselectOnMigrationOrBootChange) {
  NodeEight peer(*this);
  grpc::ServerBuilder builder;
  builder.RegisterService(&peer);
  auto secondary = builder.BuildAndStart();
  ASSERT_NE(nullptr, secondary);
  for (bool migrate : {false, true}) {
    SCOPED_TRACE(migrate);
    epoch = 1;
    replacement = 0;
    remigrated = false;
    auto client = Client("main", secondary.get());
    ASSERT_TRUE(client->Connect().ok());
    RpcBarrier old, next;
    stale = accepted = 0;
    write = [&](uint64_t sent) {
      if (sent == 1) {
        ++stale;
        old.Block();
        return RPC_OK;
      }
      EXPECT_EQ(2, sent);
      ++accepted;
      next.Block();
      return RPC_OK;
    };
    constexpr int kPermits = 8;
    constexpr int kQueued = 4;
    const auto refs = State(*client).route_refs;
    std::vector<std::future<Status>> writers;
    Writers(*client, kPermits, writers);
    EXPECT_TRUE(old.Wait(kPermits));
    Writers(*client, kQueued, writers);
    EXPECT_TRUE(Until([&] {
      return State(*client).route_refs == refs + kPermits + kQueued;
    }));
    epoch = 2;
    if (migrate)
      remigrated = true;
    else
      replacement = 7;
    EXPECT_TRUE(client->Connect().ok());
    EXPECT_TRUE(next.Wait(kQueued));
    EXPECT_EQ(kPermits, stale);
    EXPECT_EQ(kQueued, accepted);
    EXPECT_EQ(migrate ? 2 : 0, peer.puts);
    EXPECT_EQ(migrate ? 2 : 0, peer.deletes);
    next.Release();
    old.Release();
    for (auto& writer : writers) EXPECT_TRUE(writer.get().ok());
  }
  secondary->Shutdown();
}

TEST_F(RoutingClientTest,
       WarmWriteRechecksAfterAcquiringAndContentionAloneIsNotStall) {
  auto client = Client();
  ASSERT_TRUE(client->Connect().ok());
  read = [](const GetArg& arg, GetReply* reply) {
    reply->set_value(arg.key());
    return grpc::Status::OK;
  };
  RpcBarrier warm, full;
  write = [&](uint64_t sent) {
    EXPECT_EQ(2, sent);
    full.Block();
    ++accepted;
    return RPC_OK;
  };
  auto first = std::async(std::launch::async, [&] {
    std::string value;
    EXPECT_TRUE(client->Get({}, "b", &value).ok());
    warm.Block();
    return client->Delete({}, "b");
  });
  EXPECT_TRUE(warm.Wait(1));
  epoch = 2;
  EXPECT_TRUE(client->Connect().ok());
  warm.Release();
  EXPECT_TRUE(full.Wait(1));
  constexpr int kPermits = 8;
  constexpr int kExtra = kPermits + 3;
  std::vector<std::future<Status>> writers;
  const auto refs = State(*client).route_refs;
  Writers(*client, kExtra, writers);
  EXPECT_TRUE(full.Wait(kPermits));
  EXPECT_TRUE(
      Until([&] { return State(*client).route_refs == refs + kExtra; }));
  full.Release();
  EXPECT_TRUE(first.get().ok());
  for (auto& writer : writers) EXPECT_TRUE(writer.get().ok());
  EXPECT_EQ(kPermits, peak);
  EXPECT_EQ(kExtra + 1, accepted);
  EXPECT_EQ(2, queries);
  testing::internal::CaptureStdout();
  client->Close();
  const auto stalls = testing::internal::GetCapturedStdout();
  EXPECT_NE(std::string::npos, stalls.find("from_ver=1 to_ver=2 write_ops=1 "));
}
}  // namespace leveldb
