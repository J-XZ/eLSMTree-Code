#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/nvme_fail_io.h"
#include "distributed_env_util/send_request_to_core.h"
#include "spdk/bdev.h"
#include "spdk/event.h"
#include "include/spdk/nvmf.h"
#include "spdk/thread.h"
extern "C" {
#include "spdk_internal/rdma.h"
}
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_workers.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "thread_safe_printx.h"
#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace my_signal {
#if defined(__GNUC__)
__attribute__((visibility("hidden")))
#endif
void MySignal::FailNotify() {
  Notify();
}
}  // namespace my_signal

namespace {

using namespace std::chrono_literals;
using spdk_env::StorageDrainStatus;
using Clock = std::chrono::steady_clock;

class StorageDrainServer {
 public:
  explicit StorageDrainServer(const my_config::XzConfig &config)
      : generation_(
          std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
            .count()
        ),
        ib_device_names_(config.GetIbDeviceNameList()) {
    const auto ip      = config.GetClusterIpPrefix() + std::to_string(spdk_env::GetWhoAmI());
    local_ctrlr_names_ = spdk_env::CollectLocalStorageCtrlrNames(config.GetStorageNodeIpMap(), ip);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port   = htons(config.GetStorageDrainPort());
    if (inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1 || local_ctrlr_names_.empty()) {
      thread_safe_print::ThreadSafePrintLineToStdErr("invalid storage drain IP: ", ip);
      std::exit(EXIT_FAILURE);
    }
    if (!spdk_env::IsPrivateIPv4(ip)) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
        "storage drain IP is outside the private network: ", ip
      );
      std::exit(EXIT_FAILURE);
    }
    listener_  = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    int enable = 1;
    if (
      listener_ < 0 ||
      setsockopt(listener_, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)) != 0 ||
      bind(listener_, reinterpret_cast<sockaddr *>(&address), sizeof(address)) != 0 ||
      listen(listener_, 32) != 0
    ) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
        "storage drain listen failed on ", ip, ":", config.GetStorageDrainPort(), ": ",
        std::strerror(errno)
      );
      std::exit(EXIT_FAILURE);
    }
  }

  ~StorageDrainServer() {
    if (server_.joinable()) {
      server_.request_stop();
      server_.join();
    }
    close(listener_);
  }

  void Start(spdk_thread *app_thread) {
    {
      std::lock_guard lock(dispatch_mu_);
      if (stopping_) {
        return;
      }
      app_thread_ = app_thread;
    }
    server_ = std::jthread([this](std::stop_token stop) {
      Serve(stop);
    });
  }

  void SetXzDK(spdk_env::XzDK *xzdk) {
    std::lock_guard lock(xzdk_mu_);
    xzdk_ = xzdk;
  }

  void DisableDispatch() {
    std::lock_guard lock(dispatch_mu_);
    stopping_   = true;
    app_thread_ = nullptr;
    ReleasePinnedInitiatorMaps();
  }

 private:
  struct Drain {
    StorageDrainServer *server;
    spdk_env::StorageDrainRequests::Key key;
    Clock::time_point start;
  };

  static void DrainDone(void *arg, int status) {
    std::unique_ptr<Drain> drain(static_cast<Drain *>(arg));
    auto *server = drain->server;
    const auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - drain->start).count();
    thread_safe_print::ThreadSafePrintLine(
      "STORAGE_HOST_DRAIN hostnqn=" + drain->key.first +
      " target_gen=" + std::to_string(server->generation_) + " ms=" + std::to_string(ms) +
      " status=" + std::to_string(status)
    );
    if (status == 0) {
      server->requests_.Complete(drain->key, {StorageDrainStatus::kOk, server->generation_, {}});
    } else {
      server->requests_.Complete(drain->key, {StorageDrainStatus::kError, 0, "SPDK drain failed"});
    }
  }

  static void DrainOnAppThread(void *arg) {
    auto *drain  = static_cast<Drain *>(arg);
    const int rc = spdk_nvmf_tgt_disconnect_and_drain_host(
      spdk_nvmf_get_first_tgt(), drain->key.first.c_str(), DrainDone, drain
    );
    if (rc != 0) {
      DrainDone(drain, rc);
    }
  }

  struct FailCtrlr {
    StorageDrainServer *server = nullptr;
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    int rc    = 0;
    std::string ctrlr_name;
    Clock::time_point start;
  };

  static void FailCtrlrDone(void *arg, int rc) {
    std::unique_ptr<std::shared_ptr<FailCtrlr>> holder(
      static_cast<std::shared_ptr<FailCtrlr> *>(arg)
    );
    const auto &state = *holder;
    {
      std::lock_guard lock(state->mu);
      state->rc   = rc;
      state->done = true;
    }
    state->cv.notify_all();
    const auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - state->start).count();
    thread_safe_print::ThreadSafePrintLine(
      "STORAGE_FAIL_CTRLR ctrlr=" + state->ctrlr_name + " ms=" + std::to_string(ms) +
      " rc=" + std::to_string(rc)
    );
  }

  void PinInitiatorRdmaMemMapOnce() {
    if (!pinned_initiator_maps_.empty()) {
      return;
    }
    int num_devs       = 0;
    ibv_context **ctxs = rdma_get_devices(&num_devs);
    if (ctxs == nullptr) {
      return;
    }
    for (int i = 0; i < num_devs && ctxs[i] != nullptr; ++i) {
      const char *dev_name = ctxs[i]->device ? ibv_get_device_name(ctxs[i]->device) : nullptr;
      if (
        dev_name == nullptr ||
        std::find(ib_device_names_.begin(), ib_device_names_.end(), dev_name) ==
          ib_device_names_.end()
      ) {
        continue;
      }
      ibv_pd *pd = spdk_rdma_get_pd(ctxs[i]);
      if (pd == nullptr) {
        continue;
      }
      spdk_rdma_mem_map *map =
        spdk_rdma_create_mem_map(pd, nullptr, SPDK_RDMA_MEMORY_MAP_ROLE_INITIATOR);
      if (map == nullptr) {
        spdk_rdma_put_pd(pd);
        continue;
      }
      pinned_initiator_maps_.emplace_back(pd, map);
    }
    rdma_free_devices(ctxs);
  }

  void ReleasePinnedInitiatorMaps() {
    for (auto &[pd, map] : pinned_initiator_maps_) {
      if (map != nullptr) {
        spdk_rdma_free_mem_map(&map);
      }
      if (pd != nullptr) {
        spdk_rdma_put_pd(pd);
      }
    }
    pinned_initiator_maps_.clear();
  }

  static void FailCtrlrOnAppThread(void *arg) {
    const auto &state = *static_cast<std::shared_ptr<FailCtrlr> *>(arg);
    state->server->PinInitiatorRdmaMemMapOnce();
    SpdkFailNvmeIoWithoutDetach(state->ctrlr_name.c_str(), FailCtrlrDone, arg);
  }

  std::string HandleFailCtrlr(std::string_view name) {
    if (!spdk_env::IsAllowedRemoteFailCtrlrName(name, local_ctrlr_names_)) {
      return "ERR invalid ctrlr\n";
    }

    auto state        = std::make_shared<FailCtrlr>();
    state->server     = this;
    state->ctrlr_name = name;
    state->start      = Clock::now();
    auto *holder      = new std::shared_ptr<FailCtrlr>(state);
    int rc;
    {
      std::lock_guard lock(dispatch_mu_);
      rc =
        app_thread_ ? spdk_thread_send_msg(app_thread_, FailCtrlrOnAppThread, holder) : -ESHUTDOWN;
    }
    if (rc != 0) {
      FailCtrlrDone(holder, -ESHUTDOWN);
    }

    std::unique_lock lock(state->mu);
    if (!state->cv.wait_until(lock, Clock::now() + spdk_env::kStorageDrainIoTimeout, [&] {
          return state->done;
        })) {
      return "ERR timeout\n";
    }
    return state->rc == 0 ? "OK\n" : "ERR rc=" + std::to_string(state->rc) + "\n";
  }

  void Handle(int fd) {
    std::string line;
    std::string reply = "ERR invalid request\n";
    const bool read =
      spdk_env::ReadStorageDrainLine(fd, Clock::now() + spdk_env::kStorageDrainIoTimeout, &line);
    if (read && line.starts_with("DRAIN ") && spdk_env::IsStorageDrainHostNqn(line.substr(6))) {
      const spdk_env::StorageDrainRequests::Key key{line.substr(6), {}};
      auto [request, first] = requests_.Join(key);
      if (first) {
        auto *drain = new Drain{this, key, Clock::now()};
        int rc;
        {
          std::lock_guard lock(dispatch_mu_);
          rc =
            app_thread_ ? spdk_thread_send_msg(app_thread_, DrainOnAppThread, drain) : -ESHUTDOWN;
        }
        if (rc != 0) {
          DrainDone(drain, rc);
        }
      }
      const auto result = request->WaitUntil(Clock::now() + spdk_env::kStorageDrainIoTimeout);
      reply             = result.status == StorageDrainStatus::kOk
                            ? "OK " + std::to_string(result.target_gen) + "\n"
                            : "ERR " + result.error + "\n";
    } else if (read && line.starts_with("RETIRE_COMPUTE ")) {
      uint32_t id;
      uint64_t boot_inc;
      std::string peer;
      if (
        spdk_env::ParseComputeRetireRequest(
          std::string_view(line).substr(sizeof("RETIRE_COMPUTE ") - 1), &id, &boot_inc, &peer
        )
      ) {
        std::lock_guard lock(xzdk_mu_);
        bool drained = false;
        try {
          drained = xzdk_ != nullptr && xzdk_->RetireComputePeer(id, boot_inc, peer);
        } catch (const std::exception &e) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
            "RETIRE_COMPUTE ", id, " boot=", boot_inc, ": ", e.what()
          );
        }
        reply = drained ? "OK " + std::to_string(generation_) + "\n" : "ERR drain incomplete\n";
      }
    } else if (read && line.starts_with("RETIRE_CLIENT ")) {
      const std::string peer = line.substr(sizeof("RETIRE_CLIENT ") - 1);
      in_addr ipv4{};
      const auto &client_ips  = my_config::g_xz_config.GetClientNodeRpcIpList();
      const auto &compute_ips = my_config::g_xz_config.GetComputeNodeIpList();
      const bool known_compute =
        peer == my_config::g_xz_config.GetMainNodeIp() ||
        std::find(client_ips.begin(), client_ips.end(), peer) != client_ips.end() ||
        std::find(compute_ips.begin(), compute_ips.end(), peer) != compute_ips.end();
      if (inet_pton(AF_INET, peer.c_str(), &ipv4) == 1 && known_compute) {
        std::lock_guard lock(xzdk_mu_);
        if (xzdk_ == nullptr) {
          reply = "ERR XzDK unavailable\n";
        } else {
          try {
            reply = xzdk_->RetirePeers({peer}) ? "OK\n" : "ERR retirement failed\n";
          } catch (const std::exception &e) {
            thread_safe_print::ThreadSafePrintLineToStdErr("RETIRE_CLIENT ", peer, ": ", e.what());
            reply = "ERR retirement failed\n";
          }
        }
      }
    } else if (read && line.starts_with("FAIL_CTRLR ")) {
      reply = HandleFailCtrlr(std::string_view(line).substr(11));
    }
    spdk_env::WriteStorageDrainLine(fd, Clock::now() + spdk_env::kStorageDrainIoTimeout, reply);
    close(fd);
  }

  void Serve(std::stop_token stop) {
    std::vector<std::future<void>> workers;
    while (!stop.stop_requested()) {
      pollfd socket{listener_, POLLIN, 0};
      const int ready = poll(&socket, 1, 100);
      if (ready < 0 && errno == EINTR) {
        continue;
      }
      if (ready < 0 || (socket.revents & (POLLERR | POLLHUP | POLLNVAL))) {
        thread_safe_print::ThreadSafePrintLineToStdErr("storage drain listener failed");
        return;
      }
      if (ready == 0) {
        continue;
      }
      const int fd = accept4(listener_, nullptr, nullptr, SOCK_CLOEXEC | SOCK_NONBLOCK);
      if (fd < 0) {
        continue;
      }
      std::erase_if(workers, [](auto &worker) {
        return worker.wait_for(0s) == std::future_status::ready;
      });
      if (workers.size() >= 32) {
        send(fd, "ERR busy\n", sizeof("ERR busy\n") - 1, MSG_NOSIGNAL);
        close(fd);
        continue;
      }
      workers.push_back(std::async(std::launch::async, [this, fd] {
        Handle(fd);
      }));
    }
  }

  const uint64_t generation_;
  std::vector<std::string> ib_device_names_;
  std::vector<std::string> local_ctrlr_names_;
  std::vector<std::pair<ibv_pd *, spdk_rdma_mem_map *>> pinned_initiator_maps_;
  int listener_;
  std::mutex dispatch_mu_;
  std::mutex xzdk_mu_;
  spdk_env::XzDK *xzdk_    = nullptr;
  bool stopping_           = false;
  spdk_thread *app_thread_ = nullptr;
  spdk_env::StorageDrainRequests requests_;
  std::jthread server_;
};

std::string GetJson(int argc, char **argv) {
  std::string json_file = my_config::kUnsetFilePath;
  for (int i = 0; i < argc; ++i) {
    if (strcmp(argv[i], "-c") == 0 && i + 1 < argc) {
      json_file = argv[i + 1];
      break;
    }
  }
  my_config::RequireReadableFilePathOrDie("json_config_file (-c)", json_file);
  return json_file;
}

void StripXzPArgs(int &argc, char **&argv) {
  int write = 1;
  for (int i = 1; i < argc;) {
    if (strcmp(argv[i], "-p") == 0) {
      if (i + 1 >= argc) {
        thread_safe_print::ThreadSafePrintLineToStdErr("Error: -p missing key=value argument");
        std::exit(1);
      }
      std::string prop(argv[i + 1]);
      size_t eq = prop.find('=');
      if (eq == std::string::npos) {
        thread_safe_print::ThreadSafePrintLineToStdErr("Error: -p expected key=value, got:", prop);
        std::exit(1);
      }
      my_config::g_xz_config.Apply(prop.substr(0, eq), prop.substr(eq + 1));
      i += 2;
      continue;
    }
    argv[write++] = argv[i++];
  }
  argc = write;
}

void GetXzArgs(int &argc, char **&argv, std::string &storage_node_xz_rpc_reactor_core_list) {
  {
    for (int i = 1; i < argc; ++i) {
      if (strcmp(argv[i], "-xz2") == 0) {
        thread_safe_print::ThreadSafePrintLineToStdErr(
          "Error: -xz2 removed; XzDK has no worker-core list"
        );
        std::exit(1);
      }
    }
    for (int i = 1; i < argc; ++i) {
      if (strcmp(argv[i], "-xz1") == 0) {
        storage_node_xz_rpc_reactor_core_list = argv[i + 1];
        for (int j = i; j < argc - 2; ++j) {
          argv[j] = argv[j + 2];
        }
        argc -= 2;
        break;
      }
    }
  }
}

std::vector<int> GetSpdkReactorCores(int argc, char **argv) {
  for (int i = 0; i < argc; ++i) {
    if (strcmp(argv[i], "-m") != 0) {
      continue;
    }
    auto cores = my_config::ParseCpuList(argv[i + 1]);
    if (std::any_of(cores.begin(), cores.end(), [](int core) {
          return core < 0;
        })) {
      thread_safe_print::ThreadSafePrintLineToStdErr("Error: SPDK core number cannot be negative.");
      std::exit(EXIT_FAILURE);
    }
    return cores;
  }
  return {};
}

}  // namespace

int main(int argc, char **argv) {  // nvmeof target main

  std::string storage_node_xz_rpc_reactor_core_list;  // xz1

  StripXzPArgs(argc, argv);
  my_config::g_xz_config.ValidateOrDie(my_config::Role::kNvmfTarget);
  StorageDrainServer drain_server(my_config::g_xz_config);

  GetXzArgs(argc, argv, storage_node_xz_rpc_reactor_core_list);

  const auto spdk_reactor_cores             = GetSpdkReactorCores(argc, argv);

  spdk_env::storage_node_spdk_reactor_cores = spdk_reactor_cores;

  const auto xz_reactor_cores = my_config::ParseCpuList(storage_node_xz_rpc_reactor_core_list);

  thread_safe_print::ThreadSafePrintLine("nvmf target pid:", getpid());
  struct spdk_app_opts opts = {};

  spdk_app_opts_init(&opts, sizeof(opts));

  std::string reactor_mask     = my_config::FormatCpuCoreMask(spdk_reactor_cores);
  std::string json_config_file = GetJson(argc, argv);
  std::string rpc_addr         = "/tmp/nvmf_target.sock";

  opts.name                    = "nvmf";
  opts.reactor_mask            = reactor_mask.c_str();
  opts.json_config_file        = json_config_file.c_str();
  opts.rpc_addr                = rpc_addr.c_str();

  std::promise<spdk_thread *> app_ready;
  auto ready = app_ready.get_future();
  int app_rc;
  std::thread t{[&]() {
    app_rc = spdk_app_start(
      &opts,
      [](void *arg) {
        thread_safe_print::ThreadSafePrintLine("SPDK app started.");
        static_cast<std::promise<spdk_thread *> *>(arg)->set_value(spdk_thread_get_app_thread());
      },
      &app_ready
    );
    drain_server.DisableDispatch();
    spdk_app_fini();
    app_ready = {};
  }};
  try {
    drain_server.Start(ready.get());
  } catch (const std::future_error &) {
    t.join();
    return app_rc == 0 ? EXIT_FAILURE : app_rc;
  }

  thread_safe_print::ThreadSafePrintLine("SPDK NVMf target started.");

  spdk_env::ConfigurePeerBdevDelay();
  spdk_env::XzDK xz_dk(xz_reactor_cores, my_config::g_xz_config.GetXzOtherSockPort(), 2);

  drain_server.SetXzDK(&xz_dk);
  t.join();
  drain_server.SetXzDK(nullptr);
  return app_rc;
}
