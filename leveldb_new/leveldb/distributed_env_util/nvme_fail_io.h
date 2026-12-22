#pragma once

#ifdef __cplusplus
extern "C" {
#endif

struct spdk_bdev_desc;
void SpdkAbortNvmeBdevRetryIosOnCurrentThread(struct spdk_bdev_desc* desc);

/* Fail in-flight I/O and stop reconnect on this NVMe bdev or controller
 * without deleting it. Call from an SPDK thread. cb_fn is invoked on the
 * same thread that called this function. name is a bdev ("Node3n1") or
 * controller ("Node3"). This is not bdev_nvme_delete. */
void SpdkFailNvmeIoWithoutDetach(const char* name,
                                 void (*cb_fn)(void* cb_arg, int rc),
                                 void* cb_arg);

/* Detach/attach the named NVMe controller (e.g. "Node3") so the same ns
 * can be re-bound to a new RDMA IP. Must run on an SPDK thread.
 * traddr/trsvcid/nqn identify the dead RDMA path; NULL/empty matches all
 * remaining paths. Never pass path_id NULL into bdev_nvme_delete. */
void SpdkDetachNvmeController(const char* name, const char* traddr,
                              const char* trsvcid, const char* nqn,
                              void (*cb_fn)(void* cb_arg, int rc),
                              void* cb_arg);
void SpdkAttachNvmeController(const char* name, const char* traddr,
                              const char* trsvcid, const char* nqn,
                              const char* hostnqn,
                              void (*cb_fn)(void* cb_arg, int rc),
                              void* cb_arg);
int SpdkNvmeControllerExists(const char* name);

#ifdef __cplusplus
}
#endif

#ifdef __cplusplus
#include "distributed_env_util/send_request_to_core.h"
#include "my_signal.h"
#include "spdk/bdev.h"
#include "thread_safe_printx.h"
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

namespace spdk_env {

inline std::string NvmeCtrlrNameFromNs(const std::string& ns) {
  const auto pos = ns.rfind('n');
  if (pos == std::string::npos || pos == 0) {
    return ns;
  }
  return ns.substr(0, pos);
}

struct NvmeFailLatch {
  std::mutex mu;
  std::condition_variable cv;
  bool done = false;
  int rc = 0;

  void Complete(int complete_rc) {
    {
      std::lock_guard<std::mutex> g(mu);
      rc = complete_rc;
      done = true;
    }
    cv.notify_all();
  }

  void Wait() {
    std::unique_lock<std::mutex> g(mu);
    cv.wait(g, [this] { return done; });
  }
};

struct NvmeFailFlightMap {
  std::mutex mu;
  std::unordered_map<std::string, std::shared_ptr<NvmeFailLatch>> inflight;
};

inline NvmeFailFlightMap& NvmeFailFlights() {
  static NvmeFailFlightMap flights;
  return flights;
}

// Start DISABLE for this controller, or join an already-posted one. Freeze
// posts and does not wait; apply / rebind wait so AddReplica never races.
inline std::shared_ptr<NvmeFailLatch> StartOrJoinNvmeFail(
    const std::string& name, int spdk_core) {
  const std::string key = NvmeCtrlrNameFromNs(name);
  auto& flights = NvmeFailFlights();
  std::shared_ptr<NvmeFailLatch> latch;
  {
    std::lock_guard<std::mutex> g(flights.mu);
    auto it = flights.inflight.find(key);
    if (it != flights.inflight.end()) {
      thread_safe_print::FaTs("fail_nvme_join_inflight", " bdev=", name,
                              " key=", key);
      return it->second;
    }
    latch = std::make_shared<NvmeFailLatch>();
    flights.inflight[key] = latch;
  }

  struct Arg {
    std::string name;
    std::string key;
    std::shared_ptr<NvmeFailLatch> latch;
  };
  auto* arg = new Arg{name, key, latch};
  SendRequestToCore(
      spdk_core,
      [](void* p) {
        auto* a = static_cast<Arg*>(p);
        SpdkFailNvmeIoWithoutDetach(
            a->name.c_str(),
            [](void* cb, int rc) {
              auto* a = static_cast<Arg*>(cb);
              a->latch->Complete(rc);
              auto& done_flights = NvmeFailFlights();
              {
                std::lock_guard<std::mutex> g(done_flights.mu);
                auto it = done_flights.inflight.find(a->key);
                if (it != done_flights.inflight.end() &&
                    it->second == a->latch) {
                  done_flights.inflight.erase(it);
                }
              }
              delete a;
            },
            a);
      },
      arg);
  thread_safe_print::FaTs("fail_nvme_posted", " bdev=", name, " key=", key);
  return latch;
}

inline void FailNvmeBdevIoWithoutDetachAsync(const std::string& name,
                                             int spdk_core) {
  thread_safe_print::FaTs("fail_nvme_async_enter", " bdev=", name,
                          " core=", spdk_core);
  (void)StartOrJoinNvmeFail(name, spdk_core);
  thread_safe_print::FaTs("fail_nvme_async_posted", " bdev=", name);
}

inline void FailNvmeBdevIoWithoutDetachSync(const std::string& name,
                                            int spdk_core) {
  thread_safe_print::FaTs("fail_nvme_sync_enter", " bdev=", name,
                          " core=", spdk_core);
  auto latch = StartOrJoinNvmeFail(name, spdk_core);
  latch->Wait();
  thread_safe_print::FaTs("fail_nvme_wait_done", " bdev=", name,
                          " rc=", latch->rc);
  thread_safe_print::ThreadSafePrintLine("storage_failover fail_io bdev=", name,
                                         " rc=", latch->rc);
}

inline int DetachNvmeControllerSync(const std::string& name,
                                    const std::string& traddr,
                                    const std::string& trsvcid,
                                    const std::string& nqn, int spdk_core) {
  struct Arg {
    const char* name;
    const char* traddr;
    const char* trsvcid;
    const char* nqn;
    my_signal::MySignal* signal;
    int rc;
  } arg{name.c_str(), traddr.c_str(), trsvcid.c_str(), nqn.c_str(), nullptr, 0};
  my_signal::MySignal sg;
  arg.signal = &sg;
  SendRequestToCore(
      spdk_core,
      [](void* p) {
        auto* a = static_cast<Arg*>(p);
        SpdkDetachNvmeController(
            a->name, a->traddr, a->trsvcid, a->nqn,
            [](void* cb, int rc) {
              auto* a = static_cast<Arg*>(cb);
              a->rc = rc;
              a->signal->Notify();
            },
            a);
      },
      &arg);
  sg.Wait();
  thread_safe_print::ThreadSafePrintLine("add_replica detach ctrlr=", name,
                                         " traddr=", traddr, " rc=", arg.rc);
  if (arg.rc != 0) {
    return arg.rc;
  }
  /* delete queues destruct on the controller thread. Wait here so attach
   * is not stacked on a still-present disabled controller. */
  for (int i = 0; i < 2000; ++i) {
    struct Exists {
      const char* name;
      int exists;
      my_signal::MySignal* signal;
    } exists_arg{name.c_str(), 1, nullptr};
    my_signal::MySignal exists_sg;
    exists_arg.signal = &exists_sg;
    SendRequestToCore(
        spdk_core,
        [](void* p) {
          auto* a = static_cast<Exists*>(p);
          a->exists = SpdkNvmeControllerExists(a->name);
          a->signal->Notify();
        },
        &exists_arg);
    exists_sg.Wait();
    if (exists_arg.exists == 0) {
      return 0;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  thread_safe_print::ThreadSafePrintLineToAllert(
      "add_replica detach timed out waiting for ctrlr=", name);
  return -ETIMEDOUT;
}

inline int AttachNvmeControllerSync(const std::string& name,
                                    const std::string& traddr,
                                    const std::string& trsvcid,
                                    const std::string& nqn, int spdk_core,
                                    const std::string& hostnqn = "") {
  struct Arg {
    const char* name;
    const char* traddr;
    const char* trsvcid;
    const char* nqn;
    const char* hostnqn;
    my_signal::MySignal* signal;
    int rc;
  } arg{name.c_str(),
        traddr.c_str(),
        trsvcid.c_str(),
        nqn.c_str(),
        hostnqn.c_str(),
        nullptr,
        0};
  my_signal::MySignal sg;
  arg.signal = &sg;
  SendRequestToCore(
      spdk_core,
      [](void* p) {
        auto* a = static_cast<Arg*>(p);
        SpdkAttachNvmeController(
            a->name, a->traddr, a->trsvcid, a->nqn, a->hostnqn,
            [](void* cb, int rc) {
              auto* a = static_cast<Arg*>(cb);
              a->rc = rc;
              a->signal->Notify();
            },
            a);
      },
      &arg);
  sg.Wait();
  thread_safe_print::ThreadSafePrintLine("add_replica attach ctrlr=", name,
                                         " traddr=", traddr, " rc=", arg.rc);
  return arg.rc;
}

inline int WaitForBdevByName(const std::string& ns, int spdk_core) {
  for (int i = 0; i < 2000; ++i) {
    struct Exists {
      const char* name;
      int exists;
      my_signal::MySignal* signal;
    } arg{ns.c_str(), 0, nullptr};
    my_signal::MySignal sg;
    arg.signal = &sg;
    SendRequestToCore(
        spdk_core,
        [](void* p) {
          auto* a = static_cast<Exists*>(p);
          a->exists = spdk_bdev_get_by_name(a->name) != nullptr ? 1 : 0;
          a->signal->Notify();
        },
        &arg);
    sg.Wait();
    if (arg.exists != 0) {
      return 0;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  thread_safe_print::ThreadSafePrintLineToAllert(
      "add_replica timed out waiting for bdev=", ns);
  return -ETIMEDOUT;
}

}  // namespace spdk_env
#endif
