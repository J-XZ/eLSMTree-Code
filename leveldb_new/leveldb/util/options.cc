// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include "leveldb/options.h"
#include "leveldb/comparator.h"
#include "leveldb/env.h"
#include <utility>
#include <vector>

namespace leveldb {

int g_leveldb_bg_core;
int g_dispatch_apply_core = -1;
int g_main_edit_apply_core = -1;
std::vector<int> g_write_reply_cores;

Options::Options()  // NOLINT
    : comparator(BytewiseComparator()),
      env(nullptr),  // make compiler happy
      env_posix(nullptr),
      distributed_env_app(nullptr),
      spdk_env(nullptr),
      which_copy(0) {}

Options::Options(ClientType type,
                 const std::vector<int>& db_rpc_server_cpu_cores,
                 const std::vector<int>& db_rpc_client_cpu_cores,
                 const std::vector<int>& sub_compaction_worker_cpu_cores,
                 int leveldb_bg_core, int client_cnt, int which_client,
                 int copy_cnt, int which_copy, std::string config_json_path,
                 int db_rpc_server_port, std::string db_rpc_server_ip,
                 const std::vector<int>& client_rpc_server_port,
                 const std::vector<std::string>& client_rpc_server_ip)
    : config_json_path(std::move(config_json_path)),
      type(type),
      copy_cnt(copy_cnt),
      sub_compaction_worker_cpu_cores(sub_compaction_worker_cpu_cores),
      db_rpc_server_cpu_cores(db_rpc_server_cpu_cores),
      db_rpc_client_cpu_cores(db_rpc_client_cpu_cores),
      client_rpc_server_port(client_rpc_server_port),
      client_rpc_server_ip(client_rpc_server_ip),
      client_cnt(client_cnt),
      which_copy(which_copy),
      which_client(which_client),
      comparator(BytewiseComparator()),
      env(nullptr),  // make compiler happy
      env_posix(Env::Posix()),
      distributed_env_app(Env::SpdkApp(this->config_json_path)),
      spdk_env(type == ClientType::kMain
                   ? Env::ForMainNode(distributed_env_app, client_cnt)
               : type == ClientType::kClient
                   ? Env::ForClientNode(distributed_env_app)
                   : nullptr),
      db_rpc_server_port(db_rpc_server_port),
      db_rpc_server_ip(std::move(db_rpc_server_ip)) {
  thread_safe_print::ThreadSafePrintLine(
      "sub_compaction_worker_cpu_cores.size",
      sub_compaction_worker_cpu_cores.size());
  g_leveldb_bg_core = leveldb_bg_core;
}

}  // namespace leveldb
