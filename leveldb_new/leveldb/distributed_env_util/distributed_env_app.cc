#include "distributed_env_util/distributed_env_app.h"

#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/send_request_to_core.h"
#include <cstdio>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include "my_signal.h"
#include "mytest/my_config.h"
#include "spdk/env.h"
#include "spdk/event.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <pthread.h>
#include <string>
#include <unistd.h>
#include <utility>

namespace spdk_env {
DistributedEnvApp::DistributedEnvApp(std::string zk_server_host,
                                     int zk_receive_timeout,
                                     leveldb::ProcessIdentity compute_identity)
    : zk_server_host_(std::move(zk_server_host)),
      zk_receive_timeout_(zk_receive_timeout),
      compute_identity_(compute_identity),
      compute_hostnqn_(
          compute_identity.boot_inc == 0
              ? std::string{}
              : BuildComputeHostNqn(compute_identity.physical_node_id,
                                    compute_identity.boot_inc)),
      zk_client_(zk_server_host_, zk_receive_timeout_) {}

void DistributedEnvApp::StartNvmf(std::vector<int> nvmf_host_cores,
                                  const std::string& spdk_config_json_file,
                                  int mem_size_mb,
                                  bool json_config_ignore_errors) {
  if (nvmf_app_first_thread_ != nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "StartNvmf called twice in one process");
    std::abort();
  }
  my_config::RequireReadableFilePathOrDie("kConfigJsonPath",
                                          spdk_config_json_file);
  nvmf_host_core_list_ = std::move(nvmf_host_cores);
  std::ranges::sort(nvmf_host_core_list_);

  std::string reactor_mask = my_config::FormatCpuCoreMask(nvmf_host_core_list_);

  thread_safe_print::ThreadSafePrintLine("reactor_mask: ", nvmf_host_core_list_,
                                         reactor_mask);

  struct spdk_app_opts opts{};
  spdk_app_opts_init(&opts, sizeof(opts));
  opts.name = "nvmf";
  opts.reactor_mask = reactor_mask.c_str();
  char compute_config[] = "/tmp/elsmtree-compute-spdk.XXXXXX";
  if (!compute_hostnqn_.empty()) {
    std::ifstream input(spdk_config_json_file);
    const std::string json((std::istreambuf_iterator<char>(input)), {});
    const auto config = RewriteSpdkJsonWithHostNqn(json, compute_hostnqn_);
    const int fd = mkstemp(compute_config);
    if (fd < 0) throw std::runtime_error("cannot create compute SPDK JSON");
    FILE* file = fdopen(fd, "w");
    if (file == nullptr) {
      close(fd);
      unlink(compute_config);
      throw std::runtime_error("cannot open compute SPDK JSON");
    }
    const bool wrote =
        fwrite(config.data(), 1, config.size(), file) == config.size();
    const int rc = fclose(file);
    if (!wrote || rc != 0) {
      unlink(compute_config);
      throw std::runtime_error("cannot write compute SPDK JSON");
    }
  }
  opts.json_config_file =
      compute_hostnqn_.empty() ? spdk_config_json_file.c_str() : compute_config;
  opts.json_config_ignore_errors = json_config_ignore_errors;
  if (mem_size_mb >= 0) {
    opts.mem_size = mem_size_mb;
  }
  // Storage target keeps /tmp/nvmf_target.sock. Compute/copy share nodes and
  // must not steal one Unix RPC socket; pid makes each SPDK app unique.
  std::string rpc_addr =
      "/tmp/nvmf_app." + std::to_string(::getpid()) + ".sock";
  opts.rpc_addr = rpc_addr.c_str();

  thread_safe_print::ThreadSafePrintLine("start spdk app with:",
                                         opts.json_config_file);
  thread_safe_print::FaTs("nvmf_spdk_app_start");

  my_signal::MySignal signal_for_app_start;
  struct ArgForSpdkAppStart {
    my_signal::MySignal* signal_for_app_start;
    int* meta_core;
  } arg_for_spdk_app_start{
      .signal_for_app_start = &signal_for_app_start,
      .meta_core = &meta_core_,
  };

  nvmf_app_first_thread_ = std::make_unique<std::thread>([&]() -> void {
    pthread_setname_np(pthread_self(), "spdk_init");
    const int rc = spdk_app_start(
        &opts,
        [](void* arg) {
          auto* arg_for_spdk_app_start = static_cast<ArgForSpdkAppStart*>(arg);
          *arg_for_spdk_app_start->meta_core =
              static_cast<int>(spdk_env_get_first_core());
          thread_safe_print::FaTs("nvmf_reactor_ready",
                                  " core=", *arg_for_spdk_app_start->meta_core);
          arg_for_spdk_app_start->signal_for_app_start->Notify();
        },
        &arg_for_spdk_app_start);
    if (rc != 0 && meta_core_ < 0) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "spdk_app_start failed rc=", rc);
      signal_for_app_start.Notify();
    }

    spdk_env_fini();
  });

  signal_for_app_start.Wait();
  if (!compute_hostnqn_.empty()) unlink(compute_config);
  thread_safe_print::FaTs("nvmf_wait_returned", " meta_core=", meta_core_);
  if (meta_core_ < 0) {
    thread_safe_print::ThreadSafePrintLineToStdErr("StartNvmf failed");
    nvmf_app_first_thread_->join();
    nvmf_app_first_thread_.reset();
    std::abort();
  }
}

DistributedEnvApp::~DistributedEnvApp() {
  if (nvmf_app_first_thread_ == nullptr) {
    return;
  }
  SendRequestToCore(meta_core_, [](void*) { spdk_app_stop(0); }, nullptr);
  nvmf_app_first_thread_->join();
}

std::vector<int> DistributedEnvApp::GetNvmfHostCpuCores() {
  return nvmf_host_core_list_;
}
spdk_env::ZookeeperClient* DistributedEnvApp::GetZkClient() {
  return &zk_client_;
}
}  // namespace spdk_env