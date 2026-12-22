#include "xz_rpc_while_thread.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/xz_ib_wrap.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_rpc_arg_struct.h"
#include "mytest/my_config.h"
#include "rte_memcpy.h"
#include "thread_safe_printx.h"
#include <algorithm>
#include <arpa/inet.h>
#include <chrono>
#include <cstdint>
#include <ifaddrs.h>
#include <netinet/in.h>
#include <sys/types.h>
#include <vector>

namespace spdk_env {
namespace {

void BindThreadToCore(int core_id) {
  cpu_set_t cpuset;
  CPU_ZERO(&cpuset);
  CPU_SET(core_id, &cpuset);

  pthread_t thread = pthread_self();
  int rc = pthread_setaffinity_np(thread, sizeof(cpu_set_t), &cpuset);
  if (rc != 0) {
  }
}

template <bool Fence>
void SendWithBufferCleanup(XzDKClient* client, XzDK* xzdk,
                           XzDKClient::Memory mem) {
  struct SendArg {
    XzDK* xzdk;
    XzDKClient::Memory mem;
    std::vector<XzIbvSendRequestWrap> requests;
  };

  auto* send = new SendArg{.xzdk = xzdk, .mem = mem};
  auto request = XzDKClient::BuildOneSendRequest(
      mem,
      [](void* arg) {
        auto* send = static_cast<SendArg*>(arg);
        send->xzdk->FreeMemory(send->mem);
        delete send;
      },
      send);
  if constexpr (Fence) request.SetSendFence();
  send->requests.emplace_back(std::move(request));
  client->SendRequest(send->requests);
}

void SendIoFailed(XzDK* xzdk, const std::string& return_to,
                  const std::vector<uint64_t>& signal_addrs) {
  if (signal_addrs.empty() ||
      xz_rdma::XzSockWrapper::ServerUnreachable(return_to)) {
    return;
  }
  auto* client =
      TryGetClient(return_to, my_config::g_xz_config.GetXzOtherSockPort(), xzdk,
                   nullptr, nullptr, 50);
  if (client == nullptr) return;
  constexpr size_t max_signals =
      (kEachReceiveBufferSize - sizeof(IoFailedArg)) / sizeof(uint64_t);

  for (size_t sent = 0; sent < signal_addrs.size();) {
    IoFailedArg arg;
    arg.signal_cnt = std::min(max_signals, signal_addrs.size() - sent);
    const size_t signal_bytes = arg.signal_cnt * sizeof(uint64_t);
    auto mem = xzdk->AllocateMemory(sizeof(arg) + signal_bytes);
    arg.ToBuffer(mem.data);
    rte_memcpy(mem.data + sizeof(arg), signal_addrs.data() + sent,
               signal_bytes);

    SendWithBufferCleanup<false>(client, xzdk, mem);
    sent += arg.signal_cnt;
  }
}

}  // namespace

bool SendFreeBuffer(XzDK* xzdk, const std::string& peer, uint64_t token,
                    uint32_t lkey) {
  if (xz_rdma::XzSockWrapper::ServerUnreachable(peer)) return true;
  auto* client = TryGetClient(
      peer, my_config::g_xz_config.GetXzOtherSockPort(), xzdk, nullptr,
      reinterpret_cast<void*>(static_cast<uint64_t>(lkey)), 50);
  if (client == nullptr) return false;

  const auto kind = XzRpcRequestKind::kFreeBuffer;
  auto mem = xzdk->AllocateMemory(sizeof(kind) + sizeof(token));
  rte_memcpy(mem.data, &kind, sizeof(kind));
  rte_memcpy(mem.data + sizeof(kind), &token, sizeof(token));
  SendWithBufferCleanup<true>(client, xzdk, mem);
  return true;
}

thread_local std::vector<ReadTaskContext> read_task_context_list([] {
  size_t count = 100;
  for (const uint32_t id : my_config::g_xz_config.GetComputeNodeIds()) {
    if (id < kPeerBdevSlots - 1) count = std::max(count, size_t{id} + 2);
  }
  return count;
}());

void XzRpcWhileThread(int core, XzRpcWhileThreadWorkRequests* command_queue,
                      XzDK* xz_dk) {
  thread_safe_print::ThreadSafePrintLineToAllert("xz rpc while thread, core: ",
                                                 core);
  pthread_setname_np(pthread_self(), ("XzR-" + std::to_string(core)).c_str());
  BindThreadToCore(core);
  std::vector<XzRpcWorker*> worker_requests;
  worker_requests.resize(1024);
  int current_r = 0;
  std::vector<XzRpcWorkerRetirePeers*> retire_requests;

  while (true) {
    auto* worker_requests_ptr = command_queue->GetWorkerRequestsPtr();
    XzRpcWorker* work = nullptr;
    bool stop = false;
    while (worker_requests_ptr->pop(work)) {
      if (work->IsBye()) {
        stop = true;
        continue;
      }
      if (work->IsRetire()) {
        retire_requests.push_back(static_cast<XzRpcWorkerRetirePeers*>(work));
        continue;
      }
      if (worker_requests.size() <= current_r) {
        worker_requests.resize(worker_requests.size() * 2);
      }
      worker_requests[current_r++] = work;
      try {
        (*work)();
      } catch (const std::exception& e) {
        thread_safe_print::ThreadSafePrintLineToStdErr("XzR worker: ",
                                                       e.what());
      }
    }

    for (auto* retire : retire_requests) {
      std::unique_ptr<XzRpcWorkerRetirePeers> command(retire);
      bool ok = true;
      for (int i = 0; i < current_r; ++i) {
        auto* cq =
            static_cast<XzRpcWorkerCompleteQueueProcess*>(worker_requests[i]);
        if (cq != nullptr && retire->Matches(cq->State()) &&
            (!retire->keep_instance || cq->State().retired.load())) {
          if (cq->RetireAndDrainOnPoller(retire->deadline)) {
            delete cq;
            worker_requests[i] = nullptr;
          } else {
            ok = false;
          }
        }
      }
      for (const auto& ip : retire->peers) {
        DropClient(ip, my_config::g_xz_config.GetXzOtherSockPort(),
                   retire->keep_instance != 0);
      }
      retire->done.set_value(ok);
    }
    retire_requests.clear();

    for (int i = 0; i < current_r; i++) {
      if (worker_requests[i] != nullptr)
        worker_requests_ptr->push(worker_requests[i]);
    }
    current_r = 0;

    if (stop) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "XzRpcWhileThread on core ", core, "received bye command, exiting.");
      break;
    }

    for (auto& i : read_task_context_list) {
      if (i.QueueEmpty()) continue;
      try {
        i.Process(xz_dk);
      } catch (const std::exception& e) {
        thread_safe_print::ThreadSafePrintLineToStdErr("XzR read context: ",
                                                       e.what());
      }
    }
  }
}

void ReadTaskContext::Process(XzDK* xzdk) {
  std::vector<ReadRequestContext*> unfinished_read_requests;

  ReadRequestContext* request_context = nullptr;

  std::vector<uint64_t> remote_ok_write_signal_addrs;
  std::vector<ReadRequestContext*> to_process_read_requests;
  std::string return_to_x;

  TEST_OP_W_BK_W(
      //
      std::vector<std::chrono::time_point<std::chrono::high_resolution_clock>>
          process_start_times;
      uint64_t total_tasks = 0;
      //
  )

  while (read_requests_context_queue_.pop(request_context)) {
    auto type = request_context->GetContextType();

    if (type == ReadRequestContext::ContextType::kReadRequest) {
      to_process_read_requests.push_back(request_context);
    } else if (type == ReadRequestContext::ContextType::kIoFailedRequest) {
      SendIoFailed(xzdk, request_context->GetReturnTo(),
                   request_context->each_read_elem_remote_signal_addr_);
      delete request_context;
    } else if (type == ReadRequestContext::ContextType::kFreeBufferRequest) {
      SendFreeBuffer(xzdk, request_context->GetReturnTo(),
                     request_context->free_token_, request_context->GetLkey());
      delete request_context;
    } else {
      for (const auto& signal_addr :
           request_context->each_read_elem_remote_signal_addr_) {
        remote_ok_write_signal_addrs.push_back(signal_addr);
        if (return_to_x.empty()) {
          return_to_x = request_context->GetReturnTo();
        }
      }
      TEST_OP_W_BK_W(
          //
          process_start_times.push_back(request_context->start_time);
          total_tasks++;
          //
      )
      delete request_context;
    }
  }

  uint64_t current_unsend_remote_ok_write_signal_addr = 0;
  uint64_t total_unsend_remote_ok_write_signal_addr =
      remote_ok_write_signal_addrs.size();

  auto& inflight = xzdk->PeerBdev(this - read_task_context_list.data());
  const auto release = [&inflight](ReadRequestContext* request) {
    delete request;
    inflight.reads.fetch_sub(1, std::memory_order_release);
  };
  constexpr int kPeerLost = -2;
  const auto release_after_peer_loss = [&](ReadRequestContext* request) {
    request->current_ok_ = kPeerLost;
    request->failure_notified_ = true;
    if (request->ReadyToRelease() &&
        !inflight.qp_draining.load(std::memory_order_acquire)) {
      xzdk->FreeMemory(request->prefetch_buffer);
      release(request);
    } else {
      unfinished_read_requests.push_back(request);
    }
  };
  for (auto* request_context : to_process_read_requests) {
    const auto& peer = request_context->GetReturnTo();
    if (request_context->current_ok_ == kPeerLost ||
        xz_rdma::XzSockWrapper::ServerUnreachable(peer)) {
      release_after_peer_loss(request_context);
      continue;
    }

    int last_ok = -1;
    int current_ok = -1;
    request_context->ProcessReadRequest(&last_ok, &current_ok);

    if (current_ok != last_ok) {
      uint64_t remote_buffer_addr =
          request_context->each_read_elem_remote_buffer_[last_ok + 1];
      const uint32_t remote_lkey = request_context->GetLkey();
      uint64_t local_buffer_addr =  // NOLINT
          (uint64_t)request_context->prefetch_buffer.data +
          request_context->processed_bytes;  // NOLINT
      uint32_t local_rkey = request_context->prefetch_buffer.GetRKey();

      auto* client =
          TryGetClient(peer, my_config::g_xz_config.GetXzOtherSockPort(), xzdk,
                       nullptr, request_context, 50);
      if (client == nullptr) {
        release_after_peer_loss(request_context);
        continue;
      }

      auto this_round_cnt = current_ok - last_ok;

      std::vector<uint64_t> lba_cnt_list;
      std::vector<uint64_t> remote_signal_addr_list;
      lba_cnt_list.reserve(this_round_cnt);
      remote_signal_addr_list.reserve(this_round_cnt);
      for (int i = last_ok + 1; i <= current_ok; ++i) {
        request_context->processed_bytes +=
            (request_context->each_read_elem_size_[i] *
             spdk_env::kBytesPreLogicBlock);
        lba_cnt_list.push_back(request_context->each_read_elem_size_[i]);
        remote_signal_addr_list.push_back(
            request_context->each_read_elem_remote_signal_addr_[i]);
      }

      ReadBlocksPrepareOkArg arg;
      arg.remote_buffer_addr = remote_buffer_addr;
      arg.remote_lkey = remote_lkey;
      arg.local_buffer_addr = local_buffer_addr;
      arg.local_rkey = local_rkey;

      auto head_size = sizeof(arg);
      uint64_t useful_size = kEachReceiveBufferSize - head_size;
      uint64_t max_block_cnt_each_send = useful_size / sizeof(uint64_t);

      uint64_t left_block_cnt = current_ok - last_ok;
      uint64_t sent_block_size = 0;
      uint64_t sent_block_cnt = 0;

      struct FreeRequestsArg {
        std::atomic<int> cnt;
        std::vector<XzIbvSendRequestWrap> requests;
        void FreeOnce() {
          if (cnt.fetch_sub(1) == 1) {
            delete this;
          }
        }
      };
      auto* free_arg = new FreeRequestsArg;

      free_arg->cnt =
          static_cast<int>(left_block_cnt / max_block_cnt_each_send);
      if (left_block_cnt % max_block_cnt_each_send != 0) {
        free_arg->cnt += 1;
      }

      TEST_NVMEOF_RW_BK_W(
          auto current_time = std::chrono::high_resolution_clock::now();
          auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
                              current_time - request_context->start_time)
                              .count();
          thread_safe_print::ThreadSafePrintLine("WT9", duration,
                                                 left_block_cnt);)

      TEST_NVMEOF_RW_BK_W(auto start_time =
                              std::chrono::high_resolution_clock::now();)

      while (left_block_cnt > 0) {
        uint64_t this_round_block_cnt =
            std::min(left_block_cnt, max_block_cnt_each_send);
        uint64_t together_send_write_signal_addr_cnt = 0;
        if (this_round_block_cnt < max_block_cnt_each_send) {
          auto max_togegher_send_cnt =
              max_block_cnt_each_send - this_round_block_cnt;
          together_send_write_signal_addr_cnt =
              std::min(total_unsend_remote_ok_write_signal_addr -
                           current_unsend_remote_ok_write_signal_addr,
                       max_togegher_send_cnt);
        }

#ifndef NDEBUG
        // if (together_send_write_signal_addr_cnt > 0) {
        //   thread_safe_print::ThreadSafePrintLine(
        //       "together_send_write_signal_addr_cnt:",
        //       together_send_write_signal_addr_cnt);
        // }
#endif

        auto m = xzdk->AllocateMemory(
            kEachReceiveBufferSize -
            ((max_block_cnt_each_send - this_round_block_cnt -
              together_send_write_signal_addr_cnt) *
             sizeof(uint64_t)));

        arg.remote_buffer_addr = remote_buffer_addr + sent_block_size;
        arg.local_buffer_addr = local_buffer_addr + sent_block_size;

        arg.read_ok_block_cnt = this_round_block_cnt;
        arg.buffer_len = 0;

        arg.who_am_i = spdk_env::GetWhoAmI();

        auto* remote_signal_addr_ptr = (uint64_t*)(m.data + head_size);

        for (int i = 0; i < this_round_block_cnt; ++i) {
          sent_block_size +=
              lba_cnt_list[sent_block_cnt + i] * spdk_env::kBytesPreLogicBlock;
          remote_signal_addr_ptr[i] =
              remote_signal_addr_list[sent_block_cnt + i];

          arg.buffer_len +=
              lba_cnt_list[sent_block_cnt + i] * spdk_env::kBytesPreLogicBlock;
        }
        for (int i = 0; i < together_send_write_signal_addr_cnt; ++i) {
          remote_signal_addr_ptr[this_round_block_cnt + i] =
              remote_ok_write_signal_addrs
                  [current_unsend_remote_ok_write_signal_addr + i];
        }
        current_unsend_remote_ok_write_signal_addr +=
            together_send_write_signal_addr_cnt;

        arg.write_ok_block_cnt = together_send_write_signal_addr_cnt;

        arg.ToBuffer(m.data);

        // thread_safe_print::ThreadSafePrintLine(
        //     "please read:", arg.read_ok_block_cnt, "blocks from",
        //     arg.local_buffer_addr, "to", arg.remote_buffer_addr,
        //     "len:", arg.buffer_len, "arg.remote_lkey:", arg.remote_lkey,
        //     "arg.local_rkey:", arg.local_rkey);

        sent_block_cnt += this_round_block_cnt;
        left_block_cnt -= this_round_block_cnt;

        struct FreeMemArg {
          XzDKClient::Memory mem;
          FreeRequestsArg* arg{};
          XzDK* xzdk;
        };
        {
          auto* arg = new FreeMemArg{.mem = m, .arg = free_arg, .xzdk = xzdk};
          auto request = XzDKClient::BuildOneSendRequest(
              m,
              [](void* arg) {
                auto* free_arg = static_cast<FreeMemArg*>(arg);
                free_arg->xzdk->FreeMemory(free_arg->mem);
                free_arg->arg->FreeOnce();
                delete free_arg;
              },
              arg);
          free_arg->requests.emplace_back(std::move(request));
        }
      }

      client->SendRequest(free_arg->requests);

      TEST_NVMEOF_RW_BK_W(
          auto end_time = std::chrono::high_resolution_clock::now();
          duration = std::chrono::duration_cast<std::chrono::microseconds>(
                         end_time - start_time)
                         .count();
          thread_safe_print::ThreadSafePrintLine("WT10", duration,
                                                 current_ok - last_ok);)

    }  // if (current_ok != last_ok)

    SendIoFailed(xzdk, peer, request_context->TakeFailedSignalAddrs());

    if (!request_context->ReadyToRelease()) {
      unfinished_read_requests.push_back(request_context);
    } else if (current_ok < 0) {
      xzdk->FreeMemory(request_context->prefetch_buffer);
      release(request_context);
    } else {
      auto prefetch_to_free = request_context->prefetch_buffer;

      assert(prefetch_to_free.size > 0);

      who_am_i = spdk_env::GetWhoAmI();

      auto kind = XzRpcRequestKind::kMayIFreeBuffer;
      const uint32_t remote_lkey = request_context->GetLkey();
      std::string return_to = request_context->GetReturnTo();

      auto* client =
          TryGetClient(return_to, my_config::g_xz_config.GetXzOtherSockPort(),
                       xzdk, nullptr, request_context, 50);
      if (client == nullptr) {
        release_after_peer_loss(request_context);
        continue;
      }
      const uint64_t token =
          prefetch_ledger.Register(return_to, prefetch_to_free, xzdk);

      uint64_t data_size =
          sizeof(kind) + sizeof(who_am_i) + sizeof(uint64_t) + sizeof(uint32_t);

      auto msend = xzdk->AllocateMemory(data_size);

      uint64_t offset = 0;
      rte_memcpy(msend.data + offset, &kind, sizeof(XzRpcRequestKind));
      offset += sizeof(XzRpcRequestKind);
      rte_memcpy(msend.data + offset, &who_am_i, sizeof(who_am_i));
      offset += sizeof(who_am_i);
      rte_memcpy(msend.data + offset, &token, sizeof(token));
      offset += sizeof(uint64_t);
      rte_memcpy(msend.data + offset, &remote_lkey, sizeof(uint32_t));
      offset += sizeof(uint32_t);

      SendWithBufferCleanup<true>(client, xzdk, msend);

      release(request_context);
    }
  }

  if (current_unsend_remote_ok_write_signal_addr <
      total_unsend_remote_ok_write_signal_addr) {
    auto unsend_cnt = total_unsend_remote_ok_write_signal_addr -
                      current_unsend_remote_ok_write_signal_addr;

    auto* client =
        TryGetClient(return_to_x, my_config::g_xz_config.GetXzOtherSockPort(),
                     xzdk, nullptr, nullptr, 50);
    if (client == nullptr) {
      if (!xz_rdma::XzSockWrapper::ServerUnreachable(return_to_x)) {
        remote_ok_write_signal_addrs.erase(
            remote_ok_write_signal_addrs.begin(),
            remote_ok_write_signal_addrs.begin() +
                current_unsend_remote_ok_write_signal_addr);
        unfinished_read_requests.push_back(new ReadRequestContext(
            ReadRequestContext::kWriteOkRequest,
            std::move(remote_ok_write_signal_addrs), return_to_x));
      }
    } else {
      ReadBlocksPrepareOkArg arg;
      arg.read_ok_block_cnt = 0;

      auto max_send_each_time =
          (kEachReceiveBufferSize - sizeof(arg)) / sizeof(uint64_t);

      struct FreeRequestArg {
        std::atomic<int> cnt;
        std::vector<XzIbvSendRequestWrap> requests;
        std::vector<XzDKClient::Memory> memories;
        XzDK* xzdk{};
        void FreeOnce() {
          if (cnt.fetch_sub(1) == 1) {
            for (auto& m : memories) {
              xzdk->FreeMemory(m);
            }
            delete this;
          }
        }
      };

      auto* free_request_arg = new FreeRequestArg{.xzdk = xzdk};

      free_request_arg->cnt =
          (unsend_cnt + max_send_each_time - 1) / max_send_each_time;

      while (unsend_cnt > 0) {
        auto this_round_cnt = std::min(unsend_cnt, max_send_each_time);

        auto m = xzdk->AllocateMemory(
            kEachReceiveBufferSize -
            ((max_send_each_time - this_round_cnt) * sizeof(uint64_t)));

        arg.write_ok_block_cnt = this_round_cnt;
        arg.ToBuffer(m.data);
        rte_memcpy(m.data + sizeof(arg),
                   &remote_ok_write_signal_addrs
                       [current_unsend_remote_ok_write_signal_addr],
                   this_round_cnt * sizeof(uint64_t));

        current_unsend_remote_ok_write_signal_addr += this_round_cnt;
        unsend_cnt -= this_round_cnt;

        free_request_arg->memories.push_back(m);

        auto request = XzDKClient::BuildOneSendRequest(
            m,
            [](void* arg) {
              auto* free_mem_arg = static_cast<FreeRequestArg*>(arg);
              free_mem_arg->FreeOnce();
            },
            free_request_arg);
        free_request_arg->requests.emplace_back(std::move(request));
      }

      client->SendRequest(free_request_arg->requests);
    }
  }

  TEST_OP_W_BK_W(
      //
      if (!process_start_times.empty()) {
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - process_start_times[0])
                            .count();
        thread_safe_print::ThreadSafePrintLine("OT9", duration, total_tasks);
      }
      //
  )

  for (auto* ctx : unfinished_read_requests) {
    read_requests_context_queue_.push(ctx);
  }
}

}  // namespace spdk_env
