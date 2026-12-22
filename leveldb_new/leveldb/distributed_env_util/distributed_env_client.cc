#include "distributed_env_util/distributed_env_client.h"
#include "db/compaction_io_probe.h"
#include "distributed_env_util/blobfs_meta_latency.h"
#include "distributed_env_util/blobfs_proxy_reconcile.h"
#include "distributed_env_util/blobfs_proxy_routing.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/nvme_fail_io.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_sock_wrapper.h"
#include "distributed_env_util/send_request_to_core.h"
#include "leveldb/env.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "spdk/bdev.h"
#include "spdk/bdev_module.h"
#include "spdk/endian.h"
#include "spdk/env.h"
#include "spdk/thread.h"
#include "thread_safe_printx.h"
#include "xzxz.pb.h"
#include "xzxz.grpc.pb.h"
#include "xzxz_grpc_client.h"
#include <openssl/sha.h>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <iterator>
#include <mutex>
#include <sstream>
#include <string>
#include <sys/types.h>
#include <thread>
#include <algorithm>
#include <unordered_set>
#include <utility>
#include <vector>
#include "rte_memcpy.h"

namespace {

std::atomic<int> g_fa_first_transport_fail{0};

template <typename RpcPtr>
bool FileRpcReplyOk(const RpcPtr& ret) {
  return ret && ret->GetStatus()->ok();
}

template <typename RpcPtr>
leveldb::Status FileRpcTransportError(const char* op, const RpcPtr& reply,
                                      const char* missing = "no reply") {
  return leveldb::Status::IOError(
      op, reply ? reply->GetStatus()->error_message() : missing);
}

bool OpenBdevAndChannelOnCore(int core, const std::string& bdev_name,
                              spdk_bdev_event_cb_t event_cb,
                              spdk_bdev_desc** desc_out,
                              spdk_io_channel** channel_out,
                              int* open_rc_out = nullptr) {
  spdk_bdev_desc* desc = nullptr;
  spdk_io_channel* channel = nullptr;
  int open_rc = 0;
  spdk_env::RunOnCoreSync(core, [&] {
    open_rc = spdk_bdev_open_ext_ignore_write_write_cf(
        bdev_name.c_str(), true, event_cb, nullptr, &desc);
    if (open_rc == 0 && desc != nullptr) {
      channel = spdk_bdev_get_io_channel(desc);
      if (channel == nullptr) {
        spdk_bdev_close(desc);
        desc = nullptr;
      }
    }
  });
  if (open_rc_out != nullptr) *open_rc_out = open_rc;
  *desc_out = desc;
  *channel_out = channel;
  return open_rc == 0 && desc != nullptr && channel != nullptr;
}

struct CopyDataBlocksArg {
  spdk_env::BdevBindToOneThread* bdev = nullptr;
  uint32_t source_storage_node_id = 0;
  std::vector<elsmtree_copy_range> ranges;
  my_signal::MySignal* signal = nullptr;
  char* payload = nullptr;
  size_t payload_size = 0;
  spdk_nvme_cmd command{};
  spdk_bdev_io_wait_entry wait_entry{};
  std::mutex* inflight_mu = nullptr;
  std::condition_variable* inflight_cv = nullptr;
  int* inflight_count = nullptr;
};

void CompleteCopyDataBlocks(struct spdk_bdev_io* bdev_io, bool success,
                            void* cb_arg) {
  auto* arg = static_cast<CopyDataBlocksArg*>(cb_arg);
  if (bdev_io != nullptr) {
    spdk_bdev_free_io(bdev_io);
  }
  {
    std::lock_guard<std::mutex> lock(*arg->inflight_mu);
    --*arg->inflight_count;
  }
  arg->inflight_cv->notify_one();
  auto* signal = arg->signal;
  spdk_dma_free(arg->payload);
  delete arg;
  if (success) {
    signal->Notify();
  } else {
    signal->FailNotify();
  }
}

void SubmitCopyDataBlocks(void* cb_arg) {
  auto* arg = static_cast<CopyDataBlocksArg*>(cb_arg);
  for (int retry = 0; retry < 2; ++retry) {
    const int rc = spdk_bdev_nvme_io_passthru(
        arg->bdev->desc, arg->bdev->channel, &arg->command, arg->payload,
        arg->payload_size, CompleteCopyDataBlocks, arg);
    if (rc == 0) {
      return;
    }
    if (rc == -ENOMEM) {
      arg->wait_entry.bdev = spdk_bdev_desc_get_bdev(arg->bdev->desc);
      arg->wait_entry.cb_fn = SubmitCopyDataBlocks;
      arg->wait_entry.cb_arg = arg;
      const int wait_rc = spdk_bdev_queue_io_wait(
          arg->wait_entry.bdev, arg->bdev->channel, &arg->wait_entry);
      if (wait_rc == 0) {
        return;
      }
      if (wait_rc == -EINVAL) {
        continue;
      }
    }
    break;
  }
  CompleteCopyDataBlocks(nullptr, false, arg);
}

}  // namespace

// #define GET_READ_TO_RDMA_BUFFER_TIME

#ifdef GET_READ_TO_RDMA_BUFFER_TIME

namespace leveldb {
extern thread_local thread_safe_print::ThreadLocalLogBuilder tb;
}  // namespace leveldb

#endif

namespace spdk_env {

DistributedEnvClient::DistributedEnvClient(
    int which_is_this_copy,
    const std::vector<std::vector<std::string>>&
        storage_node_names_for_each_copy,
    DistributedEnvApp* app_manager)
    : copy_cnt_(storage_node_names_for_each_copy.size()),
      this_copy_(which_is_this_copy),
      zk_client_(app_manager->GetZkClient()),
      nvmf_host_core_list_(app_manager->GetNvmfHostCpuCores()),
      storage_node_names_for_each_copy_(storage_node_names_for_each_copy),
      members_watch_(zk_client_->ChildrenWatch()),
      allocator_identity_(app_manager->ComputeIdentity()),
      compute_hostnqn_(app_manager->ComputeHostNqn()),
      compute_fence_path_(ComputeFenceZkPath(
          allocator_identity_.physical_node_id, allocator_identity_.boot_inc)) {
  SetForegroundSpdkIoCores(my_config::g_xz_config.GetForegroundSpdkIoCores());
  SetReplicaSpdkIoCores(my_config::g_xz_config.GetReplicaSpdkIoCores());
  replica_copy_max_inflight_ =
      my_config::g_xz_config.GetReplicaCopyMaxInflight();
  thread_safe_print::ThreadSafePrintLine(
      "SPDK io cores foreground=", foreground_spdk_io_cores_,
      " replica=", replica_spdk_io_cores_,
      " replica_copy_max_inflight=", replica_copy_max_inflight_);

  bdevs_for_each_copy_.resize(copy_cnt_);
  large_binary_file_allocator_client_for_each_copy_.reserve(copy_cnt_);
  for (auto c = 0; c < copy_cnt_; ++c) {
    large_binary_file_allocator_client_for_each_copy_.emplace_back(
        c, zk_client_, storage_node_names_for_each_copy_[c], this);
  }

  for (int current_core : nvmf_host_core_list_) {
    for (auto c = 0; c < copy_cnt_; ++c) {
      for (const auto& storage_node_name :
           storage_node_names_for_each_copy_[c]) {
        spdk_bdev_desc* bdev = nullptr;
        spdk_io_channel* io_channel = nullptr;
        int open_rc = 0;
        const bool opened = OpenBdevAndChannelOnCore(
            current_core, storage_node_name,
            [](enum spdk_bdev_event_type type, struct spdk_bdev* /*bdev*/,
               void* /*arg*/) {
              const char* type_name = "event unknown";
              switch (type) {
                case SPDK_BDEV_EVENT_REMOVE:
                  type_name = "SPDK_BDEV_EVENT_REMOVE";
                  break;
                case SPDK_BDEV_EVENT_RESIZE:
                  type_name = "SPDK_BDEV_EVENT_RESIZE";
                  break;
                case SPDK_BDEV_EVENT_MEDIA_MANAGEMENT:
                  type_name = "SPDK_BDEV_EVENT_MEDIA_MANAGEMENT";
                  break;
                default:
                  break;
              }
              thread_safe_print::ThreadSafePrintLineToStdErr("event", type_name,
                                                             "not handle");
            },
            &bdev, &io_channel, &open_rc);
        if (!opened) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "Failed to open bdev or io_channel: slot=", c,
              " core=", current_core, " bdev=", storage_node_name,
              " rc=", open_rc, " desc=", bdev, " channel=", io_channel);
          std::abort();
        }
        thread_safe_print::ThreadSafePrintLine(
            "copy", GetWhichCopy(), "core", current_core, "open bdev",
            storage_node_name, "desc:", bdev, "channel:", io_channel);
        bdevs_for_each_copy_[c].Add(storage_node_name, current_core, io_channel,
                                    bdev);
      }
    }
  }

  LoadProxyLayout_();
  const auto& cfg = my_config::g_xz_config;
  proxy_ips_ =
      BuildProxyIpMap(cfg.GetComputeNodeIds(), cfg.GetComputeNodeIpList());
  const auto self = proxy_ips_.find(allocator_identity_.physical_node_id);
  if (allocator_identity_.boot_inc == 0 || self == proxy_ips_.end() ||
      self->second != cfg.GetClusterIpPrefix() + std::to_string(GetWhoAmI())) {
    throw std::runtime_error(
        "compute identity is outside the configured profile");
  }
  const auto registered =
      RegisterComputeBinding(zk_client_, allocator_identity_, self->second);
  if (!registered.ok()) {
    throw std::runtime_error("cannot register compute binding: " +
                             registered.ToString());
  }
  const auto members_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (!RefreshProxyRoutes_(members_deadline)) {
    if (std::chrono::steady_clock::now() >= members_deadline) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "BlobFS proxy membership initialization timed out");
      std::abort();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  members_watch_thread_ = std::thread([this] { WatchProxyMembers_(); });

  BLOB_META_LAT_START_DUMPER();
}

void BdevBindToOneThread::WriteAlignedFromRdmaBufferAsync(
    const char* buffer, uint64_t aligned_len_in_byte,
    uint64_t aligned_offset_in_byte, my_signal::MySignal* signal) {
  assert(aligned_len_in_byte % kBytesPreLogicBlock == 0);
  assert(aligned_offset_in_byte % kBytesPreLogicBlock == 0);

  struct WriteAlignedFromRdmaBufferArg {
    void* buffer;
    uint64_t begin_lba;
    uint64_t lba_cnt;
    BdevBindToOneThread* owner;
    my_signal::MySignal* signal;
  };
  TEST_TD_W_BK_W(auto start_time = std::chrono::high_resolution_clock::now();)

  SendRequestToCore(
      core,
      [](void* arg) {
        auto* args = static_cast<WriteAlignedFromRdmaBufferArg*>(arg);
        if (args->owner->desc == nullptr || args->owner->channel == nullptr) {
          args->signal->FailNotify();
          delete args;
          return;
        }

        // [xzxz]

        const int bdev_rc = spdk_bdev_write_blocks(
            args->owner->desc, args->owner->channel, args->buffer,
            args->begin_lba, args->lba_cnt,
            [](struct spdk_bdev_io* bdev_io, bool success, void* cb_arg) {
              spdk_bdev_free_io(bdev_io);
              auto* args = static_cast<WriteAlignedFromRdmaBufferArg*>(cb_arg);
              if (!success || args->owner->desc == nullptr ||
                  args->owner->channel == nullptr) {
                thread_safe_print::ThreadSafePrintLineToStdErr(
                    "Error writing to bdev");
                args->signal->FailNotify();
                delete args;
                return;
              }
// [xzxz] HAVE_WRITE_CACHE
#define HAVE_WRITE_CACHE
#ifdef HAVE_WRITE_CACHE
              const int flush_rc = spdk_bdev_flush_blocks(
                  args->owner->desc, args->owner->channel, args->begin_lba,
                  args->lba_cnt,
                  [](struct spdk_bdev_io* bdev_io, bool success, void* cb_arg) {
                    spdk_bdev_free_io(bdev_io);
                    auto* args =
                        static_cast<WriteAlignedFromRdmaBufferArg*>(cb_arg);
                    if (!success) {
                      thread_safe_print::ThreadSafePrintLineToStdErr(
                          "Error flushing");
                      args->signal->FailNotify();
                    } else {
                      args->signal->Notify();
                    }
                    delete args;
                  },
                  args);
              if (flush_rc != 0) {
                thread_safe_print::ThreadSafePrintLineToStdErr(
                    "Error flushing");
                args->signal->FailNotify();
                delete args;
              }
#else
              args->signal->Notify();
              delete args;
#endif
            },
            args);
        if (bdev_rc != 0) {
          thread_safe_print::ThreadSafePrintLineToStdErr(
              "Error writing to bdev");
          args->signal->FailNotify();
          delete args;
        }
      },
      new WriteAlignedFromRdmaBufferArg{
          .buffer = const_cast<char*>(buffer),
          .begin_lba = aligned_offset_in_byte / kBytesPreLogicBlock,
          .lba_cnt = aligned_len_in_byte / kBytesPreLogicBlock,
          .owner = this,
          .signal = signal});

  TEST_TD_W_BK_W(
      //
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
                          end_time - start_time)
                          .count();
      auto c =
          (aligned_len_in_byte + kBytesPreDataBlock - 1) / kBytesPreDataBlock;
      thread_safe_print::ThreadSafePrintLine("KT2", duration, c);

      signal->Wait();

      end_time = std::chrono::high_resolution_clock::now();
      duration = std::chrono::duration_cast<std::chrono::microseconds>(
                     end_time - start_time)
                     .count();
      thread_safe_print::ThreadSafePrintLine("KT3", duration,
                                             aligned_len_in_byte);

      signal->Notify();
      //
  )
}

// #define GET_SC_TIME

void BdevBindToOneThread::ReadToRdmaBuffsrAsync(
    char* buffer,          // NOLINT
    uint64_t len_in_byte,  // NOLINT
    uint64_t offset_in_byte, my_signal::MySignal* signal, char** ans_data,
    uint64_t* ans_size, std::atomic<bool>* read_failed) {  // NOLINT

  assert(buffer != nullptr);
  struct ReadToRdmaBufferArg {
    uint64_t offset_in_byte{};
    uint64_t len_in_byte{};
    uint64_t bytes_offset_in_begin_lba{};
    const char* buffer{};
    BdevBindToOneThread* owner{};
    char** ans_data{};
    uint64_t* ans_size{};
    my_signal::MySignal* signal{};
    std::atomic<bool>* read_failed{};
#ifdef GET_READ_TO_RDMA_BUFFER_TIME
    std::chrono::time_point<std::chrono::high_resolution_clock> start_time;
    int lba_cnt_read = 0;
    thread_safe_print::ThreadLocalLogBuilder* tb;
#endif
  };

#ifdef GET_SC_TIME
  auto start_time1 = std::chrono::high_resolution_clock::now();
#endif

  auto* marg =
      new ReadToRdmaBufferArg{.offset_in_byte = offset_in_byte,
                              .len_in_byte = len_in_byte,
                              .bytes_offset_in_begin_lba = 0,
                              .buffer = buffer,
                              .owner = this,
                              .ans_data = ans_data,
                              .ans_size = ans_size,
                              .signal = signal,
                              .read_failed = read_failed
#ifdef GET_READ_TO_RDMA_BUFFER_TIME
                              ,
                              std::chrono::high_resolution_clock::now(),
                              0,
                              &leveldb::tb
#endif
  };

  SendRequestToCore(
      core,
      [](void* arg) {
        auto* args = static_cast<ReadToRdmaBufferArg*>(arg);

        uint64_t begin_lba_to_read = 0;
        uint64_t lba_cnt_to_read = 0;
        uint64_t byte_offset_in_begin_lba = 0;

        begin_lba_to_read = args->offset_in_byte / kBytesPreLogicBlock;
        bool end_read_in_lba_end =
            (args->offset_in_byte + args->len_in_byte) % kBytesPreLogicBlock ==
            0;
        uint64_t end_lba_to_read =
            (args->offset_in_byte + args->len_in_byte) / kBytesPreLogicBlock;
        lba_cnt_to_read = end_lba_to_read - begin_lba_to_read;
        if (!end_read_in_lba_end) {
          lba_cnt_to_read++;
        }
        byte_offset_in_begin_lba = args->offset_in_byte % kBytesPreLogicBlock;
        args->bytes_offset_in_begin_lba = byte_offset_in_begin_lba;

#ifdef GET_READ_TO_RDMA_BUFFER_TIME
        args->lba_cnt_read = static_cast<int>(lba_cnt_to_read);
#endif

        const auto complete = [](struct spdk_bdev_io* spdk_bdev_io,
                                 bool success, void* arg) {
          auto* args = static_cast<ReadToRdmaBufferArg*>(arg);
          if (spdk_bdev_io != nullptr) spdk_bdev_free_io(spdk_bdev_io);
          if (!success) {
            if (args->read_failed != nullptr) {
              args->read_failed->store(true, std::memory_order_relaxed);
            } else {
              thread_safe_print::ThreadSafePrintLineToStdErr(
                  "2Error reading from bdev");
            }
          }
          if (success && args->ans_data != nullptr)
            *args->ans_data = const_cast<char*>(args->buffer) +
                              args->bytes_offset_in_begin_lba;
          if (success && args->ans_size != nullptr) {
            *args->ans_size = args->len_in_byte;
          }

#ifdef GET_READ_TO_RDMA_BUFFER_TIME
          auto end_time = std::chrono::high_resolution_clock::now();
          auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
              end_time - args->start_time);
          std::stringstream ss;
          ss << "R " << args->lba_cnt_read << " T " << duration.count() << "\n";
          args->tb->IfBeginWithThenAppend('\n', ss);
#endif

          if (!success && args->read_failed == nullptr) {
            args->signal->FailNotify();
          } else {
            args->signal->Notify();
          }
          delete args;
        };
        if (args->owner->desc == nullptr || args->owner->channel == nullptr) {
          complete(nullptr, false, arg);
          return;
        }
        const int bdev_rc = spdk_bdev_read_blocks(
            args->owner->desc, args->owner->channel,
            const_cast<char*>(args->buffer), begin_lba_to_read, lba_cnt_to_read,
            complete, arg);
        if (bdev_rc != 0) complete(nullptr, false, arg);
      },
      marg);

  {
#ifdef GET_SC_TIME
    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
        end_time - start_time1);
    if (duration > std::chrono::milliseconds(HOW_TOO_SLOW)) {
      thread_safe_print::ThreadSafePrintLine("b1: ", duration.count());
    }
#endif
  }
}

void BdevManagerSet::Add(const std::string& storage_node_name, int core,
                         spdk_io_channel* channel, spdk_bdev_desc* desc) {
  bdevs_cnt_++;
  if (!bdevs_.contains(storage_node_name)) {
    bdevs_[storage_node_name] = std::vector<BdevBindToOneThread>{};
    bdevs_[storage_node_name].resize(200);  // NOLINT
  }
  bdevs_[storage_node_name][core] =
      BdevBindToOneThread{.core = core, .channel = channel, .desc = desc};
  assert(bdevs_[storage_node_name][core].desc != nullptr);
}

BdevBindToOneThread* BdevManagerSet::Find(const std::string& storage_node_name,
                                          int core) {
  auto it = bdevs_.find(storage_node_name);
  if (it == bdevs_.end() || core < 0 ||
      static_cast<size_t>(core) >= it->second.size()) {
    return nullptr;
  }
  return &it->second[core];
}

BdevBindToOneThread& BdevManagerSet::BdevAtCore(const std::string& node,
                                                uint64_t i) {
  auto it = bdevs_.find(node);
  if (it == bdevs_.end()) {
    std::fprintf(stderr, "BdevAtCore unknown storage node: %s core=%llu known=",
                 node.c_str(), static_cast<unsigned long long>(i));
    bool first = true;
    for (const auto& [known, _] : bdevs_) {
      std::fprintf(stderr, "%s%s", first ? "" : ",", known.c_str());
      first = false;
    }
    std::fprintf(stderr, "\n");
    std::abort();
  }
  if (i >= it->second.size()) {
    std::fprintf(
        stderr, "BdevAtCore core out of range: node=%s core=%llu size=%zu\n",
        node.c_str(), static_cast<unsigned long long>(i), it->second.size());
    std::abort();
  }
  return it->second[i];
}

void BdevBindToOneThread::AllocateRdmaBufferSync(uint64_t len_in_byte,
                                                 char** ans_data,
                                                 uint64_t* ans_size) {
  int which_numa = my_config::g_xz_config.GetNumaSocket();
  *ans_data = static_cast<char*>(
      spdk_dma_malloc_socket(len_in_byte, 32, nullptr, which_numa));

  if (ans_size != nullptr) {
    *ans_size = len_in_byte;
  }
  assert(ans_data != nullptr);
  if (*ans_data == nullptr) {
    std::fprintf(stderr, "Error allocating rdma buffer. size = %llu\n",
                 static_cast<unsigned long long>(len_in_byte));
    std::abort();
  }
}

void BdevBindToOneThread::FreeRdmaBufferSync(const char* buffer) {
  spdk_dma_free(const_cast<char*>(buffer));
}

void DistributedEnvClient::LoadProxyLayout_() {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  std::string data;
  auto status =
      zk_client_->GetNodeDataSyncWithStat(kBlobfsProxyLayoutZkNode, &data);
  while (status.IsNotFound() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    status =
        zk_client_->GetNodeDataSyncWithStat(kBlobfsProxyLayoutZkNode, &data);
  }
  if (!status.ok()) {
    thread_safe_print::ThreadSafePrintLineToStdErr("Read BlobFS layout failed:",
                                                   status.ToString());
    std::abort();
  }
  std::string error;
  if (!DecodeBlobfsLayoutV2(data, &blobfs_layout_, &error) ||
      !BlobfsLayoutMatchesConfigV2(
          blobfs_layout_, my_config::g_xz_config.GetBlobfsPartitionCount(),
          storage_node_names_for_each_copy_, &error)) {
    thread_safe_print::ThreadSafePrintLineToStdErr("Invalid BlobFS layout:",
                                                   error);
    std::abort();
  }
}

int32_t DistributedEnvClient::ResolveActualPartition_(
    BlobfsDistributedFileMeta& file_meta) const {
  const auto cached = file_meta.GetActualPartition();
  if (cached >= 0) {
    return static_cast<uint32_t>(cached) < blobfs_layout_.partition_count
               ? cached
               : -1;
  }
  const int copy = file_meta.GetWhichCopy();
  const auto& clusters = file_meta.GetClusterList();
  if (copy < 0 || static_cast<size_t>(copy) >= blobfs_layout_.pools.size() ||
      clusters.empty()) {
    return -1;
  }
  for (const auto& member : blobfs_layout_.pools[copy].members) {
    if (member.bdev != file_meta.GetStorageNodeName()) continue;
    uint32_t partition = 0;
    if (BlobfsPartitionFromParentLba(member, blobfs_layout_.partition_count,
                                     clusters.front(), &partition)) {
      for (size_t i = 1; i < clusters.size(); ++i) {
        uint32_t index;
        if (!BlobfsPartitionFromParentLba(
                member, blobfs_layout_.partition_count, clusters[i], &index) ||
            index != partition)
          return -1;
      }
      file_meta.SetActualPartition(static_cast<int32_t>(partition));
      return file_meta.GetActualPartition();
    }
    break;
  }
  return -1;
}

void DistributedEnvClient::AbortFileEnvRetries(bool abort) {
  {
    std::lock_guard<std::mutex> lock(members_watch_.mu);
    file_rpc_abort_.store(abort, std::memory_order_release);
  }
  routes_refresh_cv_.notify_all();
}

bool DistributedEnvClient::RefreshProxyRoutes_(
    std::chrono::steady_clock::time_point deadline) {
  do {
    members_watch_.fired.exchange(false, std::memory_order_acq_rel);
    std::vector<std::string> children;
    const auto status = zk_client_->GetChildrenWithWatch(
        kBlobfsProxyMembersZkNode, &children, &members_watch_);
    if (!status.ok()) {
      members_watch_.fired.store(true, std::memory_order_release);
      return false;
    }

    auto live = ParseProxyMembers(children, proxy_ips_);
    live.erase(std::remove_if(live.begin(), live.end(),
                              [this](const auto& m) {
                                const auto entry =
                                    initial_member_entries_
                                        .try_emplace(m.node_id, m.entry_name)
                                        .first;
                                return entry->second != m.entry_name;
                              }),
               live.end());
    const auto* current = current_proxy_routes_.load(std::memory_order_acquire);
    if (current && current->live.size() == live.size() &&
        std::all_of(live.begin(), live.end(), [current](const auto& m) {
          return current->live.count(m.node_id) != 0;
        })) {
      continue;
    }

    auto next = std::make_shared<ProxyRouteSnapshot>();
    const auto& cfg = my_config::g_xz_config;
    for (const auto& member : live) {
      const auto id = member.node_id;
      const auto& ip = proxy_ips_.at(id);
      auto& client = file_clients_by_node_[id];
      if (!client) {
        const auto address =
            ip + ":" + std::to_string(cfg.GetBlobfsProxyPort());
        client = std::make_shared<grpc_file_env_client_type>(
            address, 1, std::vector<int>{}, "grpc_file_env_c", 100, 1000);
      }
      next->live.emplace(id, ProxyRoute{id, client});
    }
    const auto routes = ComputePartitionRoutes(blobfs_layout_.partition_count,
                                               cfg.GetProxyNodeIds(), live);
    next->partitions.resize(blobfs_layout_.partition_count);
    for (size_t p = 0; p < routes.size(); ++p) {
      next->partitions[p] = next->live.at(routes[p]);
    }
    const auto* published = next.get();
    auto previous = std::atomic_exchange(
        &proxy_routes_,
        std::shared_ptr<const ProxyRouteSnapshot>(std::move(next)));
    if (previous) previous_proxy_routes_.push_back(std::move(previous));
    current_proxy_routes_.store(published, std::memory_order_release);
  } while (members_watch_.fired.load(std::memory_order_acquire) &&
           !stop_members_watch_.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline);

  return true;
}

void DistributedEnvClient::WatchProxyMembers_() {
  using namespace std::chrono_literals;
  std::unique_lock<std::mutex> lock(members_watch_.mu);
  for (;;) {
    const bool refresh = members_watch_.cv.wait_for(lock, 200ms, [this] {
      return routes_refresh_pending_ ||
             members_watch_.fired.load(std::memory_order_acquire) ||
             stop_members_watch_.load(std::memory_order_acquire);
    });
    if (stop_members_watch_.load(std::memory_order_acquire)) return;
    if (!refresh) continue;

    routes_refresh_pending_ = true;
    lock.unlock();
    const bool ok = RefreshProxyRoutes_(std::chrono::steady_clock::now() + 60s);
    lock.lock();
    last_route_refresh_ = std::chrono::steady_clock::now();
    routes_refresh_pending_ = false;
    routes_refresh_cv_.notify_all();
    if (!ok)
      members_watch_.cv.wait_for(lock, 200ms, [this] {
        return stop_members_watch_.load(std::memory_order_acquire);
      });
  }
}

void DistributedEnvClient::RequestProxyRouteRefresh_(
    const ProxyRouteSnapshot* observed,
    std::chrono::steady_clock::time_point deadline) {
  using namespace std::chrono_literals;
  std::unique_lock<std::mutex> lock(members_watch_.mu);
  if (observed != current_proxy_routes_.load(std::memory_order_acquire)) return;
  if (!routes_refresh_pending_) {
    if (std::chrono::steady_clock::now() - last_route_refresh_ < 50ms) return;
    routes_refresh_pending_ = true;
    members_watch_.cv.notify_one();
  }
  const auto previous_refresh = last_route_refresh_;
  routes_refresh_cv_.wait_until(lock, deadline, [this, previous_refresh] {
    return last_route_refresh_ != previous_refresh ||
           file_rpc_abort_.load(std::memory_order_acquire) ||
           stop_members_watch_.load(std::memory_order_acquire);
  });
}

template <typename Arg, typename Reply>
auto DistributedEnvClient::CallFileRpcSync_(
    const char* op, uint32_t partition,
    grpc::Status (XzxzServiceTest::Stub::*rpc)(grpc::ClientContext*, const Arg&,
                                               Reply*),
    const Arg& arg, std::string_view metadata_key,
    const std::string& metadata) {
  using namespace std::chrono_literals;
  const int budget_sec = FileRpcBudgetTls() > 0 ? FileRpcBudgetTls()
                                                : kBlobfsProxyFileRpcBudgetSec;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(budget_sec);
  std::unique_ptr<AsyncClientCallBaseWithType<Reply>> last;
  grpc_file_env_client_type* failed_client = nullptr;
  bool retrying = false;
  while (!stop_members_watch_.load(std::memory_order_acquire) &&
         !file_rpc_abort_.load(std::memory_order_acquire)) {
    auto remaining = deadline - std::chrono::steady_clock::now();
    if (remaining <= 0ms) break;
    const auto* routes = current_proxy_routes_.load(std::memory_order_acquire);
    auto* client =
        routes ? routes->partitions[partition].client.get() : nullptr;
    if (failed_client && (!client || client == failed_client)) {
      std::unique_lock<std::mutex> lock(members_watch_.mu);
      routes_refresh_cv_.wait_until(lock, deadline, [&] {
        return routes !=
                   current_proxy_routes_.load(std::memory_order_acquire) ||
               file_rpc_abort_.load(std::memory_order_acquire) ||
               stop_members_watch_.load(std::memory_order_acquire);
      });
      continue;
    }
    using Duration = std::chrono::steady_clock::duration;
    if (client && retrying) {
      const auto connect_deadline =
          std::chrono::system_clock::now() +
          std::min<Duration>(remaining, std::chrono::milliseconds(
                                            kBlobfsProxyConnectDeadlineMs));
      if (!client->WaitUntilAnyReady(connect_deadline)) client = nullptr;
      remaining = deadline - std::chrono::steady_clock::now();
      if (remaining <= 0ms) break;
    }
    if (client) {
      XzGrpcAttemptOptions opts;
      opts.deadline =
          std::chrono::system_clock::now() +
          std::min<Duration>(remaining, std::chrono::milliseconds(
                                            kBlobfsProxyFileOpDeadlineMs));
      std::optional<Arg> retry;
      const Arg* request = &arg;
      if constexpr (std::is_same_v<Arg, CreateFilePbArg>) {
        if (retrying) {
          retry.emplace(arg).set_retry(true);
          request = &*retry;
        }
      }
      if (metadata_key.empty()) {
        last = client->CallSync<Arg, Reply>(rpc, *request, opts);
      } else {
        last = std::make_unique<AsyncClientCallBaseWithType<Reply>>();
        XzGrpcApplyAttempt(&last->rep_.context, opts);
        last->rep_.context.AddMetadata(std::string(metadata_key), metadata);
        auto* stub = client->GetNextStub<kFileEnvRpcChannelCnt>();
        last->rep_.status =
            (stub->*rpc)(&last->rep_.context, *request, &last->rep_.reply);
      }
      if (last->GetStatus()->ok()) {
        const auto& status = last->GetReplyConstRef().status();
        if (status == kBlobfsProxyLoadingStatus) {
          std::this_thread::sleep_until(
              std::min(deadline, std::chrono::steady_clock::now() + 50ms));
          continue;
        }
        if (status != kBlobfsProxyNotOwnerStatus) {
          if (retrying && status.empty()) {
            thread_safe_print::FaTs("client_writable_confirmed", " op=", op);
          }
          return last;
        }
      } else {
        if (g_fa_first_transport_fail.exchange(1) == 0) {
          thread_safe_print::FaTs("client_transport_fail_first", " op=", op);
        }
        failed_client = client;
      }
    }
    retrying = true;
    RequestProxyRouteRefresh_(routes, deadline);
    std::this_thread::sleep_until(
        std::min(deadline, std::chrono::steady_clock::now() + 50ms));
  }
  thread_safe_print::ThreadSafePrintLineToStdErr(
      "file RPC", op,
      file_rpc_abort_.load(std::memory_order_acquire)
          ? "aborted"
          : "exhausted retry budget");
  return last;
}

DistributedEnvClient::~DistributedEnvClient() {
  for (auto& allocator : large_binary_file_allocator_client_for_each_copy_) {
    allocator.StopReturningBlocks();
  }
  BLOB_META_LAT_STOP_DUMPER();
  {
    std::lock_guard<std::mutex> lock(members_watch_.mu);
    stop_members_watch_.store(true, std::memory_order_release);
  }
  members_watch_.cv.notify_all();
  routes_refresh_cv_.notify_all();
  if (members_watch_thread_.joinable()) {
    members_watch_thread_.join();
  }
  for (auto c = 0; c < copy_cnt_; ++c) {
    for (int core : nvmf_host_core_list_) {
      for (const std::string& storage_node_name :
           storage_node_names_for_each_copy_[c]) {
        const auto& binding =
            bdevs_for_each_copy_[c].BdevAtCore(storage_node_name, core);
        RunOnCoreSync(core, [&] {
          if (binding.channel != nullptr) spdk_put_io_channel(binding.channel);
          if (binding.desc != nullptr) spdk_bdev_close(binding.desc);
        });
      }
    }
  }
}

BlobfsMetaWritebacks::ScopedMetaWriteback::ScopedMetaWriteback(
    BlobfsMetaWritebacks& writebacks, uint64_t copy, std::string_view basename)
    : writebacks_(writebacks), key_(copy, basename) {
  std::lock_guard<std::mutex> lock(writebacks_.mu_);
  ++writebacks_.inflight_[key_];
}

BlobfsMetaWritebacks::ScopedMetaWriteback::~ScopedMetaWriteback() {
  {
    std::lock_guard<std::mutex> lock(writebacks_.mu_);
    const auto it = writebacks_.inflight_.find(key_);
    if (--it->second != 0) return;
    writebacks_.inflight_.erase(it);
  }
  writebacks_.cv_.notify_all();
}

void BlobfsMetaWritebacks::Drain(uint64_t copy) {
  std::unique_lock lock(mu_);
  cv_.wait(lock, [&] {
    auto it = inflight_.lower_bound({copy, {}});
    return it == inflight_.end() || it->first.first != copy;
  });
}

void DistributedEnvClient::FileDeleteHintCache::ClearSlot(uint64_t copy) {
  for (auto& shard : shards_) {
    std::lock_guard lock(shard.mu);
    std::erase_if(shard.map, [copy](const auto& item) {
      return item.first.first == copy;
    });
  }
}

void BlobfsMetaWritebacks::Wait(uint64_t copy, std::string_view basename) {
  const Key key(copy, basename);
  std::unique_lock<std::mutex> lock(mu_);
  cv_.wait(lock, [&] { return inflight_.find(key) == inflight_.end(); });
}

DistributedEnvClient::FileDeleteHintCache::Shard&
DistributedEnvClient::FileDeleteHintCache::ForKey(uint64_t copy,
                                                  std::string_view basename) {
  const size_t hash =
      std::hash<std::string_view>{}(basename) ^ std::hash<uint64_t>{}(copy);
  return shards_[hash % kDeleteHintShards];
}

void DistributedEnvClient::FileDeleteHintCache::Put(
    uint64_t copy, std::string_view file_name,
    const BlobfsDistributedFileMeta& meta) {
  const auto basename = CanonicalBlobfsBasename(file_name);
  if (basename.empty() || meta.GetZkVersion() < 0 ||
      !meta.HasCompleteBlobfsMeta()) {
    return;
  }
  auto& shard = ForKey(copy, basename);
  Key key(copy, basename);
  std::lock_guard lock(shard.mu);
  if (shard.map.size() >= kMaxHintsPerShard && !shard.map.contains(key)) {
    shard.map.erase(shard.map.begin());
  }
  shard.map.insert_or_assign(
      std::move(key), FileDeleteHint{meta.GetStorageNodeName(),
                                     meta.GetFileSize(), meta.GetZkVersion()});
}

bool DistributedEnvClient::FileDeleteHintCache::Take(uint64_t copy,
                                                     std::string_view file_name,
                                                     FileDeleteHint* out) {
  const auto basename = CanonicalBlobfsBasename(file_name);
  auto& shard = ForKey(copy, basename);
  std::lock_guard lock(shard.mu);
  const auto it = shard.map.find(Key(copy, basename));
  if (it == shard.map.end()) return false;
  *out = std::move(it->second);
  shard.map.erase(it);
  return true;
}

void DistributedEnvClient::FileDeleteHintCache::Erase(
    uint64_t copy, std::string_view file_name) {
  const auto basename = CanonicalBlobfsBasename(file_name);
  auto& shard = ForKey(copy, basename);
  std::lock_guard lock(shard.mu);
  shard.map.erase(Key(copy, basename));
}

leveldb::Status DistributedEnvClient::CreateFileInGivenCopySync(
    const std::string& file_name, uint64_t which_copy, uint64_t file_size_mb,
    BlobfsDistributedFileMeta& created_meta, uint64_t file_size_bytes,
    bool defer_zk, const leveldb::ProcessIdentity* writer) {
#ifdef ELSMTREE_BLOB_META
  bool publish_deferred = false;
  const BlobMetaLatencyScope timer([&](uint64_t ns) {
    if (publish_deferred) {
      created_meta.SetCreateRpcNs(ns);
    } else {
      BlobMetaLatency::Get().RecordForCopy(BlobMetaOp::kCreate, which_copy, ns);
    }
  });
#endif
  meta_writebacks_.Wait(which_copy, CanonicalBlobfsBasename(file_name));
  CreateFilePbArg arg;
  arg.set_file_name(file_name);
  arg.set_file_size_mb(file_size_mb);
  arg.set_file_size_bytes(file_size_bytes);
  arg.set_which_copy(which_copy);
  const auto partition =
      InitialPartitionForFile(file_name, blobfs_layout_.partition_count);
  arg.set_defer_zk(defer_zk);
  if (defer_zk && writer) SetBlobfsWriter(&arg, *writer);
  auto ret = CallFileRpcSync_(
      "CreateFilePb", partition, &XzxzServiceTest::Stub::CreateFilePb, arg,
      defer_zk ? kComputeFenceRpcMetadata : std::string_view{},
      compute_fence_path_);
  if (!FileRpcReplyOk(ret)) {
    return FileRpcTransportError("CreateFilePb", ret, "exhausted retry budget");
  }
  const auto& reply = ret->GetReplyConstRef();
  const std::string& app = reply.status();
  if (app == kBlobfsCreateNoSpaceStatus) {
    return leveldb::Status::NoSpace(app);
  }
  if (!app.empty()) {
    return leveldb::Status::IOError("CreateFilePb", app);
  }
  if (created_meta.DecodeFrom(reply.encoded_meta().data(),
                              reply.encoded_meta().size())) {
    created_meta.SetFileName(file_name);
    created_meta.SetWhichCopy(static_cast<int>(which_copy));
    created_meta.SetZkVersion(reply.zk_version());
    created_meta.SetPoolReadyVersion(reply.pool_ready_version());
    if ((defer_zk ? created_meta.GetZkVersion() < 0 &&
                        created_meta.GetPoolReadyVersion() >= 0
                  : created_meta.GetZkVersion() >= 0) &&
        ResolveActualPartition_(created_meta) ==
            static_cast<int32_t>(partition)) {
      if (!defer_zk) delete_hints_.Put(which_copy, file_name, created_meta);
#ifdef ELSMTREE_BLOB_META
      publish_deferred = defer_zk;
#endif
      return leveldb::Status::OK();
    }
  }
  created_meta.Clear();
  return leveldb::Status::Corruption(file_name,
                                     "invalid CreateFilePb metadata");
}

leveldb::Status DistributedEnvClient::OpenOrCreateWritableFileSync(
    const std::string& file_name, uint64_t which_copy, uint64_t file_size_mb,
    BlobfsDistributedFileMeta* out, bool create_new,
    const leveldb::ProcessIdentity* writer) {
  out->Clear();
  if (!create_new) {
    auto status = GetFileMetaSync(which_copy, file_name, *out);
    if (!status.IsNotFound()) return status;
  }
  return CreateFileInGivenCopySync(
      file_name, which_copy, file_size_mb, *out,
      create_new && file_size_mb == 0 ? kCompactionSstInitialFileBytes : 0,
      create_new && (file_size_mb == 0 || file_name.starts_with("MANIFEST-")),
      writer);
}

leveldb::Status DistributedEnvClient::DeleteFileInGivenCopySync(
    const std::string& file_name, uint64_t which_copy) {
#ifdef ELSMTREE_BLOB_META
  const BlobMetaLatencyScope timer([which_copy](uint64_t ns) {
    BlobMetaLatency::Get().RecordForCopy(BlobMetaOp::kDelete, which_copy, ns);
  });
#endif
  const std::string basename(CanonicalBlobfsBasename(file_name));
  if (basename.empty()) {
    return leveldb::Status::InvalidArgument("DeleteFilePb empty basename");
  }
  meta_writebacks_.Wait(which_copy, basename);
  DeleteFilePbArg arg;
  FillDeleteArg_(basename, which_copy, &arg);
  return DeleteFileInGivenCopySyncWithArg(
      arg, InitialPartitionForFile(basename, blobfs_layout_.partition_count));
}

void DistributedEnvClient::FillDeleteArg_(const std::string& basename,
                                          uint64_t which_copy,
                                          DeleteFilePbArg* arg) {
  arg->set_file_name(basename);
  arg->set_which_copy(which_copy);
  FileDeleteHint hint;
  if (delete_hints_.Take(which_copy, basename, &hint)) {
    arg->set_storage_node_name(std::move(hint.storage_node_name));
    arg->set_file_size(hint.file_size);
    arg->set_has_expected_zk_version(true);
    arg->set_expected_zk_version(hint.zk_version);
  }
}

leveldb::Status DistributedEnvClient::DeleteFileInGivenCopySyncWithArg(
    const DeleteFilePbArg& arg, uint32_t partition) {
  auto ret = CallFileRpcSync_(
      "DeleteFilePb", partition, &XzxzServiceTest::Stub::DeleteFilePb, arg,
      compute_fence_path_.empty() ? std::string_view{}
                                  : kComputeFenceRpcMetadata,
      compute_fence_path_);
  if (!FileRpcReplyOk(ret)) {
    return FileRpcTransportError("DeleteFilePb", ret);
  }
  const auto& status = ret->GetReplyConstRef().status();
  return status.empty() || status.compare(0, 8, "NotFound") == 0
             ? leveldb::Status::OK()
             : leveldb::Status::IOError("DeleteFilePb", status);
}

leveldb::Status DistributedEnvClient::DeleteFilesInGivenCopySync(
    const std::vector<std::string>& file_names, uint64_t which_copy,
    std::vector<leveldb::Status>* statuses) {
#ifdef ELSMTREE_BLOB_META
  const BlobMetaLatencyScope timer(
      [which_copy, count = file_names.size()](uint64_t ns) {
        BlobMetaLatency::Get().RecordForCopy(BlobMetaOp::kDelete, which_copy,
                                             ns, count);
      },
      file_names.size() > 1);
#endif
  if (statuses != nullptr) statuses->clear();
  if (file_names.empty()) return leveldb::Status::OK();
  if (file_names.size() == 1) {
    auto status = DeleteFileInGivenCopySync(file_names.front(), which_copy);
    if (statuses != nullptr) statuses->push_back(status);
    return status;
  }

  std::vector<leveldb::Status> results(file_names.size());
  std::map<std::string, std::vector<size_t>> indices_by_name;
  for (size_t i = 0; i < file_names.size(); ++i) {
    const auto basename = CanonicalBlobfsBasename(file_names[i]);
    if (basename.empty()) {
      results[i] =
          leveldb::Status::InvalidArgument("DeleteFilePb empty basename");
    } else {
      indices_by_name[std::string(basename)].push_back(i);
    }
  }

  using NameEntry = decltype(indices_by_name)::value_type;
  std::map<uint32_t, std::vector<const NameEntry*>> partitions;
  for (const auto& entry : indices_by_name) {
    meta_writebacks_.Wait(which_copy, entry.first);
    const auto partition =
        InitialPartitionForFile(entry.first, blobfs_layout_.partition_count);
    partitions[partition].push_back(&entry);
  }

  constexpr size_t kDeleteBatchSize = 64;
  struct Chunk {
    uint32_t partition;
    DeleteFilesBatchPbArg arg;
    std::vector<const NameEntry*> entries;
  };
  std::vector<Chunk> chunks;
  for (const auto& [partition, entries] : partitions) {
    for (size_t off = 0; off < entries.size(); off += kDeleteBatchSize) {
      const size_t n = std::min(kDeleteBatchSize, entries.size() - off);
      auto& chunk = chunks.emplace_back(Chunk{partition, {}, {}});
      chunk.entries.assign(entries.begin() + off, entries.begin() + off + n);
      for (const auto* entry : chunk.entries) {
        FillDeleteArg_(entry->first, which_copy, chunk.arg.add_items());
      }
    }
  }

  const int budget_sec = FileRpcBudgetTls();
  const auto run_chunk = [&](const Chunk& chunk) {
    FileRpcBudgetGuard budget(budget_sec);
    std::vector<leveldb::Status> item_statuses;
    const auto status = chunk.entries.size() == 1
                            ? DeleteFileInGivenCopySyncWithArg(
                                  chunk.arg.items(0), chunk.partition)
                            : DeleteFilesBatch(chunk.arg, &item_statuses);
    for (size_t i = 0; i < chunk.entries.size(); ++i) {
      const auto& item_status =
          item_statuses.empty() ? status : item_statuses[i];
      for (const size_t index : chunk.entries[i]->second) {
        results[index] = item_status;
      }
    }
  };

  if (!chunks.empty()) {
    std::vector<std::future<void>> pending;
    pending.reserve(chunks.size() - 1);
    for (size_t i = 1; i < chunks.size(); ++i) {
      pending.push_back(
          std::async(std::launch::async, run_chunk, std::cref(chunks[i])));
    }
    run_chunk(chunks.front());
    for (auto& work : pending) work.get();
  }

  leveldb::Status first_error;
  for (const auto& result : results) {
    if (!result.ok()) {
      first_error = result;
      break;
    }
  }
  if (statuses != nullptr) *statuses = std::move(results);
  return first_error;
}

leveldb::Status DistributedEnvClient::DeleteFilesBatch(
    const DeleteFilesBatchPbArg& arg, std::vector<leveldb::Status>* statuses) {
  statuses->clear();
  if (arg.items().empty()) {
    return leveldb::Status::InvalidArgument("DeleteFilesBatchPb empty batch");
  }
  const auto count = blobfs_layout_.partition_count;
  const auto partition =
      InitialPartitionForFile(arg.items(0).file_name(), count);
  for (const auto& item : arg.items()) {
    if (InitialPartitionForFile(item.file_name(), count) != partition) {
      return leveldb::Status::InvalidArgument(
          "DeleteFilesBatchPb spans partitions");
    }
  }

  auto ret =
      CallFileRpcSync_("DeleteFilesBatchPb", partition,
                       &XzxzServiceTest::Stub::DeleteFilesBatchPb, arg,
                       compute_fence_path_.empty() ? std::string_view{}
                                                   : kComputeFenceRpcMetadata,
                       compute_fence_path_);
  if (!FileRpcReplyOk(ret)) {
    return FileRpcTransportError("DeleteFilesBatchPb", ret);
  }
  const auto& reply = ret->GetReplyConstRef();
  if (!reply.status().empty()) {
    return leveldb::Status::IOError("DeleteFilesBatchPb", reply.status());
  }
  if (reply.statuses_size() != arg.items_size()) {
    return leveldb::Status::Corruption(
        "DeleteFilesBatchPb unexpected status count");
  }
  statuses->reserve(arg.items_size());
  for (const auto& status : reply.statuses()) {
    statuses->push_back(
        status.empty() || status.compare(0, 8, "NotFound") == 0
            ? leveldb::Status::OK()
            : leveldb::Status::IOError("DeleteFilesBatchPb", status));
  }
  return leveldb::Status::OK();
}

leveldb::Status DistributedEnvClient::DeleteDeferredBlobSync(
    const BlobfsDistributedFileMeta& meta) {
#ifdef ELSMTREE_BLOB_META
  bool attempted_rpc = false;
  const BlobMetaLatencyScope timer([&](uint64_t ns) {
    if (attempted_rpc) {
      BlobMetaLatency::Get().RecordForCopy(
          BlobMetaOp::kDelete, static_cast<uint64_t>(meta.GetWhichCopy()), ns);
    }
  });
#endif
  if (meta.GetWhichCopy() < 0 || !meta.HasCompleteBlobfsMeta() ||
      meta.GetFileName().empty()) {
    return leveldb::Status::InvalidArgument(
        "DeleteDeferredBlobSync invalid metadata");
  }
  delete_hints_.Erase(static_cast<uint64_t>(meta.GetWhichCopy()),
                      meta.GetFileName());
  DeleteFilePbArg arg;
  arg.set_defer_zk(true);
  arg.set_which_copy(meta.GetWhichCopy());
  arg.set_file_name(meta.GetFileName());
  arg.set_storage_node_name(meta.GetStorageNodeName());
  arg.set_file_size(meta.GetFileSize());
  if (meta.GetZkVersion() >= 0) {
    arg.set_has_expected_zk_version(true);
    arg.set_expected_zk_version(meta.GetZkVersion());
  }
  const auto partition = InitialPartitionForFile(
      meta.GetFileName(), blobfs_layout_.partition_count);
#ifdef ELSMTREE_BLOB_META
  attempted_rpc = true;
#endif
  auto reply = CallFileRpcSync_(
      "DeleteFilePb", partition, &XzxzServiceTest::Stub::DeleteFilePb, arg,
      compute_fence_path_.empty() ? std::string_view{}
                                  : kComputeFenceRpcMetadata,
      compute_fence_path_);
  if (!FileRpcReplyOk(reply)) {
    return FileRpcTransportError("DeleteFilePb", reply);
  }
  const auto& status = reply->GetReplyConstRef().status();
  return status.empty() ? leveldb::Status::OK()
                        : leveldb::Status::IOError("DeleteFilePb", status);
}

leveldb::Status DistributedEnvClient::PrepareAppend_(
    BlobfsDistributedFileMeta& file_meta, uint64_t size_in_byte) {
  const auto used = file_meta.GetCurrentUsedSize();
  if (size_in_byte > UINT64_MAX - used) {
    return leveldb::Status::InvalidArgument("BlobFS append size overflow");
  }
  const auto end = used + size_in_byte;
  if (end > file_meta.GetFileSize()) {
    auto status = AddSizeToFileSync_(file_meta, end - file_meta.GetFileSize());
    if (!status.ok()) return status;
  }
  file_meta.SetCurrentUsedSize(std::max(end, file_meta.GetCurrentUsedSize()));
  return leveldb::Status::OK();
}

template <auto Write>
leveldb::Status DistributedEnvClient::AppendAsync_(
    BlobfsDistributedFileMeta& file_meta, uint64_t size_in_byte,
    const char* data, my_signal::MySignal* sg) {
  if (size_in_byte != 0) {
    const auto begin = file_meta.GetCurrentUsedSize();
    auto status = PrepareAppend_(file_meta, size_in_byte);
    if (!status.ok()) return status;
    if (data != nullptr) {
      (this->*Write)(file_meta, begin, size_in_byte, data, sg);
      return status;
    }
  }
  sg->Notify();
  return leveldb::Status::OK();
}

leveldb::Status DistributedEnvClient::AppendToFileAsync(
    BlobfsDistributedFileMeta& file_meta, uint64_t size_in_byte,
    const char* data, my_signal::MySignal* sg) {
  return AppendAsync_<&DistributedEnvClient::WriteToFileAsync>(
      file_meta, size_in_byte, data, sg);
}

leveldb::Status DistributedEnvClient::AppendFromDmaBufferToFileAsync(
    BlobfsDistributedFileMeta& file_meta, uint64_t size_in_byte,
    const char* data, my_signal::MySignal* sg) {
  return AppendAsync_<&DistributedEnvClient::WriteToFileFromDmaBufferAsync>(
      file_meta, size_in_byte, data, sg);
}

leveldb::Status DistributedEnvClient::GetFileMetaSync(
    uint64_t which_copy, std::string_view file_name,
    BlobfsDistributedFileMeta& file_meta) {
#ifdef ELSMTREE_BLOB_META
  const BlobMetaLatencyScope timer(
      [which_copy](uint64_t ns) {
        BlobMetaLatency::Get().RecordReadForCopy(which_copy, ns, false);
      },
      !BlobMetaReadSuppressed());
#endif
  const auto name = CanonicalBlobfsBasename(file_name);
  const auto node_name =
      BlobfsFileZkPath(which_copy, name, blobfs_layout_.partition_count);
  ZookeeperClient::PendingRequest pending;
  const auto enqueued = zk_client_->GetDataOfNodeAsync(node_name, &pending);
  if (!enqueued.ok()) return enqueued;
  const auto st = ZookeeperClient::WaitForRequest(pending, &file_meta);
  if (!st.ok()) return st;
  if (file_meta.GetCurrentUsedSize() > file_meta.GetFileSize()) {
    return leveldb::Status::Corruption(node_name, "invalid BlobFS used size");
  }
  file_meta.SetFileName(name);
  file_meta.SetWhichCopy(static_cast<int>(which_copy));
  file_meta.SetClean();
  delete_hints_.Put(which_copy, name, file_meta);
  return leveldb::Status::OK();
}

leveldb::Status DistributedEnvClient::PublishFileMetasMultiSync(
    const std::vector<BlobfsDistributedFileMeta*>& files) {
#ifdef ELSMTREE_BLOB_META
  const auto publish_start = std::chrono::steady_clock::now();
#endif
  const auto status = PublishFileMetasMulti(
      zk_client_, blobfs_layout_.partition_count, files, allocator_identity_);
#ifdef ELSMTREE_BLOB_META
  const auto pub_ns =
      BlobMetaElapsedNs(publish_start, std::chrono::steady_clock::now());
  if (!files.empty()) {
    auto& latency = BlobMetaLatency::Get();
    latency.Record(BlobMetaOp::kPublishMulti, pub_ns, files.size());
    const auto per_file_pub_ns = pub_ns / files.size();
    for (const auto* meta : files) {
      if (meta->GetWhichCopy() >= 0) {
        latency.RecordForCopy(BlobMetaOp::kCreate,
                              static_cast<uint64_t>(meta->GetWhichCopy()),
                              meta->GetCreateRpcNs() + per_file_pub_ns);
      }
    }
  }
#endif
  if (status.ok()) {
    for (const auto* meta : files) {
      delete_hints_.Put(static_cast<uint64_t>(meta->GetWhichCopy()),
                        meta->GetFileName(), *meta);
    }
  }
  return status;
}

leveldb::Status DistributedEnvClient::PublishFileMetasMulti(
    ZookeeperClient* zk, uint32_t partition_count,
    const std::vector<BlobfsDistributedFileMeta*>& files,
    leveldb::ProcessIdentity identity) {
  if (files.empty()) return leveldb::Status::OK();
  std::map<std::string, int32_t> checks;
  if (identity.boot_inc != 0) {
    checks.emplace(
        ComputeFenceZkPath(identity.physical_node_id, identity.boot_inc), 0);
  }
  std::vector<ZkMultiOp> creates;
  creates.reserve(files.size());
  for (const auto* meta : files) {
    const auto name = CanonicalBlobfsBasename(meta->GetFileName());
    if (name.empty() || meta->GetWhichCopy() < 0 || meta->GetZkVersion() >= 0 ||
        !meta->HasCompleteBlobfsMeta() ||
        meta->GetCurrentUsedSize() > meta->GetFileSize()) {
      return leveldb::Status::InvalidArgument("invalid deferred file metadata");
    }
    const auto slot = meta->GetWhichCopy();
    const auto partition = InitialPartitionForFile(name, partition_count);
    if (meta->GetPoolReadyVersion() >= 0) {
      const auto [it, inserted] = checks.try_emplace(
          BlobfsPoolReadyZkPath(slot, partition), meta->GetPoolReadyVersion());
      if (!inserted && it->second != meta->GetPoolReadyVersion()) {
        return leveldb::Status::Aborted("conflicting pool ready versions");
      }
    }
    creates.push_back(MakeBlobfsCreateOp(*meta, name, partition_count));
  }
  std::vector<ZkMultiOp> ops;
  ops.reserve(checks.size() + creates.size());
  AppendBlobfsReadyChecks(checks, &ops);
  for (auto& create : creates) ops.push_back(std::move(create));

  const auto status = zk->MultiSync(ops);
  if (!status.ok()) return status;
  for (auto* meta : files) {
    meta->SetZkVersion(0);
    meta->SetClean();
  }
  return status;
}

leveldb::Status DistributedEnvClient::PutFileMeta(
    BlobfsDistributedFileMeta& file_meta) {
  if (file_meta.GetZkVersion() < 0)
    return PublishFileMetasMultiSync({&file_meta});
  if (!file_meta.IsDirty()) return leveldb::Status::OK();
  const auto basename = CanonicalBlobfsBasename(file_meta.GetFileName());
  if (!file_meta.HasCompleteBlobfsMeta() || basename.empty() ||
      file_meta.GetWhichCopy() < 0 ||
      ResolveActualPartition_(file_meta) !=
          static_cast<int32_t>(InitialPartitionForFile(
              basename, blobfs_layout_.partition_count))) {
    return leveldb::Status::InvalidArgument("PutFileMeta invalid metadata",
                                            file_meta.GetFileName());
  }

  const auto copy = static_cast<uint64_t>(file_meta.GetWhichCopy());
  BlobfsMetaWritebacks::ScopedMetaWriteback writeback(meta_writebacks_, copy,
                                                      basename);
  const auto path =
      BlobfsFileZkPath(copy, basename, blobfs_layout_.partition_count);
  const auto status =
      UpdatePublishedMeta_(compute_fence_path_, path, file_meta);
  if (status.ok()) delete_hints_.Put(copy, basename, file_meta);
  return status;
}

leveldb::Status DistributedEnvClient::UpdatePublishedMeta_(
    const std::string& fence, const std::string& path,
    BlobfsDistributedFileMeta& file_meta) {
  return PutFileMetaWithOps(
      file_meta,
      [&](const std::vector<char>& data, int32_t expected, int32_t* version) {
        if (fence.empty())
          return zk_client_->SetNodeDataSyncWithVersion(path, data, expected,
                                                        version);
        std::vector<int32_t> versions;
        auto result = zk_client_->FencedMultiSync(
            fence,
            {{ZkMultiOp::kSet, path, expected,
              std::string(data.begin(), data.end())}},
            &versions);
        if (result.ok()) *version = versions.back();
        return result;
      },
      [&](BlobfsDistributedFileMeta* latest) {
        std::string data;
        int32_t version = -1;
        auto s = zk_client_->GetNodeDataSyncWithStat(path, &data, &version);
        if (!s.ok()) return s;
        if (version < 0 || !latest->DecodeFrom(data.data(), data.size())) {
          return leveldb::Status::Corruption("invalid published metadata",
                                             path);
        }
        latest->SetWhichCopy(file_meta.GetWhichCopy());
        latest->SetZkVersion(version);
        ResolveActualPartition_(*latest);
        return leveldb::Status::OK();
      });
}

BdevBindToOneThread& DistributedEnvClient::BdevForFile_(
    const BlobfsDistributedFileMeta& file_meta) {
  const int copy = file_meta.GetWhichCopy();
  if (copy < 0 || static_cast<size_t>(copy) >= bdevs_for_each_copy_.size()) {
    std::fprintf(stderr,
                 "blobfs meta which_copy out of range: %d copies=%zu file=%s "
                 "storage=%s clusters=%zu\n",
                 copy, bdevs_for_each_copy_.size(),
                 file_meta.GetFileName().c_str(),
                 file_meta.GetStorageNodeName().c_str(),
                 file_meta.GetClusterList().size());
    std::abort();
  }
  if (file_meta.GetClusterList().empty() ||
      file_meta.GetStorageNodeName().empty()) {
    std::fprintf(stderr,
                 "blobfs meta incomplete file=%s copy=%d size=%llu "
                 "clusters=%zu storage=%s\n",
                 file_meta.GetFileName().c_str(), copy,
                 static_cast<unsigned long long>(file_meta.GetFileSize()),
                 file_meta.GetClusterList().size(),
                 file_meta.GetStorageNodeName().c_str());
    std::abort();
  }
  return bdevs_for_each_copy_[static_cast<size_t>(copy)].BdevAtCore(
      file_meta.GetStorageNodeName(), GetRandomNvmfCore_());
}

void DistributedEnvClient::CopyDataBlocksAsync(
    uint64_t which_copy, const std::string& destination_storage_node,
    uint32_t source_storage_node_id,
    const std::vector<elsmtree_copy_range>& ranges,
    my_signal::MySignal* signal) {
  if (signal == nullptr || which_copy >= bdevs_for_each_copy_.size() ||
      ranges.empty() || ranges.size() > ELSMTREE_COPY_MAX_RANGES) {
    if (signal != nullptr) {
      signal->FailNotify();
    }
    return;
  }
  for (const auto& range : ranges) {
    if (range.block_count == 0 ||
        range.block_count > ELSMTREE_COPY_MAX_BLOCKS_PER_RANGE) {
      signal->FailNotify();
      return;
    }
  }

  const int core = GetReplicaSpdkCore_();
  auto* bdev =
      bdevs_for_each_copy_[which_copy].Find(destination_storage_node, core);
  if (bdev == nullptr || !bdev->IsInited() || bdev->desc == nullptr) {
    signal->FailNotify();
    return;
  }
  auto* arg = new CopyDataBlocksArg;
  {
    std::unique_lock<std::mutex> lock(replica_copy_inflight_mu_);
    replica_copy_inflight_cv_.wait(lock, [this] {
      return replica_copy_inflight_ < replica_copy_max_inflight_;
    });
    ++replica_copy_inflight_;
  }
  arg->source_storage_node_id = source_storage_node_id;
  arg->ranges = ranges;
  arg->signal = signal;
  arg->bdev = bdev;
  arg->inflight_mu = &replica_copy_inflight_mu_;
  arg->inflight_cv = &replica_copy_inflight_cv_;
  arg->inflight_count = &replica_copy_inflight_;
  SendRequestToCore(
      core,
      [](void* cb_arg) {
        auto* args = static_cast<CopyDataBlocksArg*>(cb_arg);
        args->payload_size = args->ranges.size() * sizeof(elsmtree_copy_range);
        args->payload = static_cast<char*>(
            spdk_dma_malloc_socket(args->payload_size, 32, nullptr,
                                   my_config::g_xz_config.GetNumaSocket()));
        if (args->payload == nullptr) {
          CompleteCopyDataBlocks(nullptr, false, args);
          return;
        }

        auto* wire_ranges =
            reinterpret_cast<elsmtree_copy_range*>(args->payload);
        for (size_t i = 0; i < args->ranges.size(); ++i) {
          to_le64(&wire_ranges[i].source_lba, args->ranges[i].source_lba);
          to_le64(&wire_ranges[i].destination_lba,
                  args->ranges[i].destination_lba);
          to_le32(&wire_ranges[i].block_count, args->ranges[i].block_count);
          to_le32(&wire_ranges[i].reserved, 0);
        }
        args->ranges.clear();
        args->command.opc = SPDK_NVME_OPC_ELSMTREE_COPY;
        to_le32(&args->command.cdw10, args->source_storage_node_id);
        to_le32(&args->command.cdw11,
                static_cast<uint32_t>(args->payload_size /
                                      sizeof(elsmtree_copy_range)));
        SubmitCopyDataBlocks(args);
      },
      arg);
}

leveldb::Status DistributedEnvClient::AddSizeToFileSync_(
    BlobfsDistributedFileMeta& file_meta, uint64_t more_size_in_byte) {
  const auto& file_name = file_meta.GetFileName();
  const int which_copy = file_meta.GetWhichCopy();
  const int32_t partition = ResolveActualPartition_(file_meta);
  const uint64_t file_size = file_meta.GetFileSize();
  if (!file_meta.HasCompleteBlobfsMeta() || file_name.empty() ||
      partition < 0 ||
      static_cast<uint32_t>(partition) !=
          InitialPartitionForFile(file_name, blobfs_layout_.partition_count) ||
      more_size_in_byte > UINT64_MAX - file_size) {
    return leveldb::Status::InvalidArgument(
        "ReserveFilePb invalid metadata or size", file_name);
  }

  const uint64_t need = file_size + more_size_in_byte;
  const uint64_t target_size = AlignBlobfsReserveMoreBytes(need);
  if (target_size < need || target_size <= file_size) {
    return leveldb::Status::InvalidArgument("ReserveFilePb invalid target size",
                                            file_name);
  }
  ReserveFilePbArg arg;
  arg.set_which_copy(which_copy);
  arg.set_file_name(file_name);
  arg.set_target_size_bytes(target_size);
  const bool deferred = file_meta.GetZkVersion() < 0;
  arg.set_defer_zk(deferred);
  arg.set_storage_node_name(file_meta.GetStorageNodeName());
  arg.set_current_file_size(file_size);

  auto ret =
      CallFileRpcSync_("ReserveFilePb", static_cast<uint32_t>(partition),
                       &XzxzServiceTest::Stub::ReserveFilePb, arg,
                       deferred ? kComputeFenceRpcMetadata : std::string_view{},
                       compute_fence_path_);
  if (!FileRpcReplyOk(ret)) {
    return FileRpcTransportError("ReserveFilePb", ret,
                                 "exhausted retry budget");
  }
  const auto& reply = ret->GetReplyConstRef();
  if (!reply.status().empty()) {
    return leveldb::Status::IOError("ReserveFilePb", reply.status());
  }
  BlobfsDistributedFileMeta decoded;
  const auto& encoded = reply.encoded_meta();
  if (!decoded.DecodeFrom(encoded.data(), encoded.size())) {
    return leveldb::Status::Corruption("ReserveFilePb invalid metadata",
                                       file_name);
  }
  decoded.SetWhichCopy(which_copy);
  decoded.SetZkVersion(reply.zk_version());
  ResolveActualPartition_(decoded);
  return MergeReservedBlobfsMeta(file_meta, decoded, target_size);
}

namespace {

struct ExtentPlan {
  uint64_t first_cluster;
  uint64_t last_cluster;
  uint64_t first_lba_in_cluster;
  uint64_t last_lba_in_cluster;
  uint64_t first_byte_in_lba;
  uint64_t lba_count;
  bool partial_last_lba;

  uint64_t DmaBytes() const { return lba_count * kBytesPreLogicBlock; }
};

inline bool ComputeExtentPlan(uint64_t offset, uint64_t size,
                              size_t cluster_count, ExtentPlan& plan) {
  if (size == 0) {
    plan = {};
    return true;
  }
  if (size - 1 > UINT64_MAX - offset) return false;

  const uint64_t last_byte = offset + (size - 1);
  const uint64_t first_byte_in_lba = offset % kBytesPreLogicBlock;
  const uint64_t tail = first_byte_in_lba + size % kBytesPreLogicBlock;
  const uint64_t lba_count =
      size / kBytesPreLogicBlock +
      (tail + kBytesPreLogicBlock - 1) / kBytesPreLogicBlock;
  if (last_byte / kBytesPreCluster >= cluster_count ||
      lba_count > UINT64_MAX / kBytesPreLogicBlock) {
    return false;
  }

  plan = {offset / kBytesPreCluster,
          last_byte / kBytesPreCluster,
          offset % kBytesPreCluster / kBytesPreLogicBlock,
          last_byte % kBytesPreCluster / kBytesPreLogicBlock,
          first_byte_in_lba,
          lba_count,
          tail % kBytesPreLogicBlock != 0};
  return true;
}

template <typename Visit>
inline void ForEachClusterExtent(const std::vector<uint64_t>& clusters,
                                 const ExtentPlan& plan, Visit visit) {
  uint64_t left = plan.lba_count;
  uint64_t cluster = plan.first_cluster;
  uint64_t lba_in_cluster = plan.first_lba_in_cluster;
  uint64_t buffer_offset = 0;
  while (left != 0) {
    const uint64_t count = std::min(left, kLbaPreCluster - lba_in_cluster);
    const uint64_t bytes = count * kBytesPreLogicBlock;
    visit((clusters[cluster] + lba_in_cluster) * kBytesPreLogicBlock, bytes,
          buffer_offset);
    left -= count;
    buffer_offset += bytes;
    ++cluster;
    lba_in_cluster = 0;
  }
}

}  // namespace

void DistributedEnvClient::WriteToFileAsync(
    BlobfsDistributedFileMeta& file_meta, uint64_t offset_in_byte,
    uint64_t size_in_byte, const char* data, my_signal::MySignal* sg) {
  const auto& clusters = file_meta.GetClusterList();
  ExtentPlan plan;
  if (!ComputeExtentPlan(offset_in_byte, size_in_byte, clusters.size(), plan)) {
    sg->FailNotify();
    return;
  }
  if (plan.lba_count == 0) {
    sg->Notify();
    return;
  }
  auto& bdev = BdevForFile_(file_meta);

  const bool read_first = plan.first_byte_in_lba != 0;
  const bool read_last =
      plan.partial_last_lba && (plan.lba_count != 1 || !read_first);
  leveldb::compaction_io_probe::AccIdxWrite(plan.DmaBytes());
  if (read_first) leveldb::compaction_io_probe::AccIdxRead(kBytesPreLogicBlock);
  if (read_last) leveldb::compaction_io_probe::AccIdxRead(kBytesPreLogicBlock);

  char* dma_buffer = nullptr;
  BdevBindToOneThread::AllocateRdmaBufferSync(plan.DmaBytes(), &dma_buffer,
                                              nullptr);
  sg->RegisgerClearFn(spdk_dma_free, dma_buffer);

  const auto read_edge = [&](char* buffer, uint64_t lba) {
    my_signal::MySignal edge;
    bdev.ReadToRdmaBuffsrAsync(buffer, kBytesPreLogicBlock,
                               lba * kBytesPreLogicBlock, &edge, nullptr,
                               nullptr);
    edge.Wait();
    return !edge.Failed();
  };

  if ((read_first && !read_edge(dma_buffer, clusters[plan.first_cluster] +
                                                plan.first_lba_in_cluster)) ||
      (read_last &&
       !read_edge(dma_buffer + plan.DmaBytes() - kBytesPreLogicBlock,
                  clusters[plan.last_cluster] + plan.last_lba_in_cluster))) {
    sg->FailNotify();
    return;
  }
  rte_memcpy(dma_buffer + plan.first_byte_in_lba, data, size_in_byte);

  ForEachClusterExtent(
      clusters, plan,
      [&](uint64_t offset, uint64_t bytes, uint64_t buffer_offset) {
        bdev.WriteAlignedFromRdmaBufferAsync(dma_buffer + buffer_offset, bytes,
                                             offset, sg->RegisterSubSignal());
      });
  sg->Notify();
}

void DistributedEnvClient::WriteToFileFromDmaBufferAsync(
    BlobfsDistributedFileMeta& file_meta, uint64_t offset_in_byte,
    uint64_t size_in_byte, const char* data, my_signal::MySignal* sg) {
  const auto& clusters = file_meta.GetClusterList();
  ExtentPlan plan;
  if (!ComputeExtentPlan(offset_in_byte, size_in_byte, clusters.size(), plan) ||
      plan.first_byte_in_lba != 0) {
    sg->FailNotify();
    return;
  }
  if (plan.lba_count == 0) {
    sg->Notify();
    return;
  }
  auto& bdev = BdevForFile_(file_meta);
  leveldb::compaction_io_probe::AccIdxWrite(plan.DmaBytes());

  ForEachClusterExtent(
      clusters, plan,
      [&](uint64_t offset, uint64_t bytes, uint64_t buffer_offset) {
        bdev.WriteAlignedFromRdmaBufferAsync(data + buffer_offset, bytes,
                                             offset, sg->RegisterSubSignal());
      });
  sg->Notify();
}

void DistributedEnvClient::ReadFromFileAsync(
    const BlobfsDistributedFileMeta& file_meta, uint64_t offset_in_byte,
    uint64_t size_in_byte, char** spdk_dma_buffer, char** ans_data,
    uint64_t* ans_size, my_signal::MySignal* sg,
    std::atomic<bool>* read_failed) {
  const auto& clusters = file_meta.GetClusterList();
  const uint64_t file_size = file_meta.GetFileSize();
  ExtentPlan plan;
  const bool valid =
      offset_in_byte <= file_size &&
      size_in_byte <= file_size - offset_in_byte &&
      ComputeExtentPlan(offset_in_byte, size_in_byte, clusters.size(), plan);
  if (!valid || plan.lba_count == 0) {
    *spdk_dma_buffer = nullptr;
    *ans_data = nullptr;
    *ans_size = 0;
    if (valid) {
      sg->Notify();
    } else if (read_failed) {
      read_failed->store(true, std::memory_order_relaxed);
      sg->Notify();
    } else {
      sg->FailNotify();
    }
    return;
  }

  auto& bdev = BdevForFile_(file_meta);
  assert(bdev.IsInited());
  leveldb::compaction_io_probe::AccIdxRead(plan.DmaBytes());
  BdevBindToOneThread::AllocateRdmaBufferSync(plan.DmaBytes(), spdk_dma_buffer,
                                              nullptr);
  *ans_data = *spdk_dma_buffer + plan.first_byte_in_lba;
  *ans_size = size_in_byte;
  const bool have_multi_read = clusters.size() > 1;
  ForEachClusterExtent(
      clusters, plan,
      [&](uint64_t offset, uint64_t bytes, uint64_t buffer_offset) {
        bdev.ReadToRdmaBuffsrAsync(
            *spdk_dma_buffer + buffer_offset, bytes, offset,
            have_multi_read ? sg->RegisterSubSignal() : sg, nullptr, nullptr,
            read_failed);
      });
  if (have_multi_read) sg->Notify();
}

void DistributedEnvClient::ValidateSpdkIoCores_(
    const char* name, const std::vector<int>& cores) const {
  std::unordered_set<int> seen;
  for (int core : cores) {
    if (!seen.insert(core).second) {
      std::fprintf(stderr,
                   "DistributedEnvClient: %s contains duplicate core %d\n",
                   name, core);
      std::fflush(stderr);
      std::abort();
    }
    if (std::find(nvmf_host_core_list_.begin(), nvmf_host_core_list_.end(),
                  core) == nvmf_host_core_list_.end()) {
      std::fprintf(stderr,
                   "DistributedEnvClient: %s core %d is not in the NVMf host "
                   "core list\n",
                   name, core);
      std::fflush(stderr);
      std::abort();
    }
  }
}

void DistributedEnvClient::SetForegroundSpdkIoCores(
    const std::vector<int>& cores) {
  if (cores.empty()) {
    foreground_spdk_io_cores_ = nvmf_host_core_list_;
    return;
  }
  ValidateSpdkIoCores_("foreground_spdk_io_cores", cores);
  foreground_spdk_io_cores_ = cores;
}

void DistributedEnvClient::SetReplicaSpdkIoCores(
    const std::vector<int>& cores) {
  if (cores.empty()) {
    replica_spdk_io_cores_ = nvmf_host_core_list_;
    return;
  }
  ValidateSpdkIoCores_("replica_spdk_io_cores", cores);
  replica_spdk_io_cores_ = cores;
}

int DistributedEnvClient::GetRandomNvmfCore_() {
  const size_t n = foreground_spdk_io_cores_.size();
  if (n == 0) {
    std::abort();
  }
  if (n == 1) {
    return foreground_spdk_io_cores_[0];
  }
  size_t flush_n = static_cast<size_t>(leveldb::config::kNvmfFlushReactorCount);
  if (flush_n >= n) {
    flush_n = n - 1;
  }
  if (flush_n == 0) {
    flush_n = 1;
  }
  if (leveldb::tls_nvmf_flush_io) {
    return foreground_spdk_io_cores_[(n - flush_n) +
                                     ((which_flush_core_++) % flush_n)];
  }
  const size_t compact_n = n - flush_n;
  return foreground_spdk_io_cores_[(which_core_++) % compact_n];  // NOLINT
}

int DistributedEnvClient::GetReplicaSpdkCore_() {
  const size_t n = replica_spdk_io_cores_.size();
  if (n == 0) {
    std::abort();
  }
  return replica_spdk_io_cores_[(which_replica_core_++) % n];
}

char* DistributedEnvClient::AllocateDmaBuffer(uint64_t size) {
  char* ret1 = nullptr;
  spdk_env::BdevBindToOneThread::AllocateRdmaBufferSync(size, &ret1, nullptr);
  return static_cast<char*>(ret1);
}

void DistributedEnvClient::FreeDmaBuffer(char*& buffer) {
  BdevBindToOneThread::FreeRdmaBufferSync(buffer);
  buffer = nullptr;
}

uint64_t DistributedEnvClient::AllocateBlockInCurrentCopySync(
    int which_copy, uint64_t* generation) {
  const auto copy =
      which_copy >= 0 ? static_cast<uint64_t>(which_copy) : GetWhichCopy();
  return large_binary_file_allocator_client_for_each_copy_[copy]
      .AllocateGroupBlockSync(copy, 1, generation)
      .front();
}

std::vector<uint64_t> DistributedEnvClient::AllocateBlocksInCurrentCopySync(
    uint64_t num_blocks, int which_copy) {
  const auto copy =
      which_copy >= 0 ? static_cast<uint64_t>(which_copy) : GetWhichCopy();
  return large_binary_file_allocator_client_for_each_copy_[copy]
      .AllocateGroupBlockSync(copy, num_blocks);
}

leveldb::Status DistributedEnvClient::ReportBlockUsedInCurrentCopy(
    const std::vector<uint64_t>& blocks) {
  return ReportBlockUsedInGivenCopy(blocks, GetWhichCopy());
}

leveldb::Status DistributedEnvClient::ReportBlockUsedInGivenCopy(
    const std::vector<uint64_t>& blocks, uint64_t which_copy) {
  if (which_copy >= large_binary_file_allocator_client_for_each_copy_.size()) {
    return leveldb::Status::InvalidArgument("Invalid allocator copy",
                                            std::to_string(which_copy));
  }
  return large_binary_file_allocator_client_for_each_copy_[which_copy]
      .ReportBlockUsed(blocks, which_copy);
}

leveldb::Status DistributedEnvClient::RegisterComputeBinding(
    ZookeeperClient* zk, leveldb::ProcessIdentity identity,
    const std::string& ip) {
  const auto path =
      ComputeFenceZkPath(identity.physical_node_id, identity.boot_inc);
  const auto parent = path.substr(0, path.rfind('/'));
  auto status = zk->EnsureParentPaths({kZkRootNode + parent});
  if (!status.ok()) return status;
  const auto payload =
      BuildComputeHostNqn(identity.physical_node_id, identity.boot_inc) + " " +
      ip + " " + std::to_string(identity.boot_inc);
  int32_t version = -1;
  status = zk->CreateNodeSyncWithStat(path, payload, &version);
  if (!status.ok()) return status;
  return version == 0
             ? leveldb::Status::OK()
             : leveldb::Status::Corruption("compute binding initial version");
}

leveldb::Status DistributedEnvClient::VerifyComputeBinding(
    uint32_t node_id, uint64_t boot_inc, const std::string& ip) const {
  const auto peer = proxy_ips_.find(node_id);
  if (boot_inc == 0 || peer == proxy_ips_.end() || peer->second != ip) {
    return leveldb::Status::InvalidArgument("invalid compute binding", ip);
  }
  std::string data;
  int32_t version = -1;
  const auto status = zk_client_->GetNodeDataSyncWithStat(
      ComputeFenceZkPath(node_id, boot_inc), &data, &version);
  if (!status.ok()) return status;
  const auto expected = BuildComputeHostNqn(node_id, boot_inc) + " " + ip +
                        " " + std::to_string(boot_inc);
  if (data != expected) {
    return leveldb::Status::Corruption("compute binding mismatch", ip);
  }
  return version == 0 ? leveldb::Status::OK()
                      : leveldb::Status::Aborted("compute instance fenced", ip);
}

leveldb::Status DistributedEnvClient::FenceComputeInstance(uint32_t node_id,
                                                           uint64_t boot_inc) {
  const auto* peer = ComputeFencePeer(proxy_ips_, node_id, boot_inc);
  if (!peer)
    return leveldb::Status::InvalidArgument("invalid compute fence identity");
  return FenceComputeBinding_(zk_client_, node_id, boot_inc, *peer);
}

leveldb::Status DistributedEnvClient::FenceComputeBinding_(
    ZookeeperClient* zk, uint32_t node_id, uint64_t boot_inc,
    const std::string& ip) {
  const auto path = ComputeFenceZkPath(node_id, boot_inc);
  const auto expected = BuildComputeHostNqn(node_id, boot_inc) + " " + ip +
                        " " + std::to_string(boot_inc);
  const auto fenced = expected + " fenced";
  for (int attempt = 0; attempt < 2; ++attempt) {
    std::string data;
    int32_t version = -1;
    auto status = zk->GetNodeDataSyncWithStat(path, &data, &version);
    if (!status.ok()) return status;
    if ((version == 1 && data == fenced) ||
        (version == 2 && data == expected + " drained"))
      return leveldb::Status::OK();
    if (version != 0 || data != expected) {
      return leveldb::Status::Corruption("compute fence binding mismatch",
                                         path);
    }
    status = zk->SetNodeDataSyncWithVersion(
        path, std::vector<char>(fenced.begin(), fenced.end()), 0, nullptr);
    if (!status.IsAborted()) return status;
  }
  return leveldb::Status::Aborted("compute fence version changed", path);
}

leveldb::Status DistributedEnvClient::ReconcileDeadComputeObjects_(
    uint32_t node_id, uint64_t boot_inc) {
  const auto path = ComputeFenceZkPath(node_id, boot_inc);
  const auto* routes = current_proxy_routes_.load(std::memory_order_acquire);
  if (routes == nullptr || routes->live.empty()) {
    return leveldb::Status::IOError("no live BlobFS proxy routes");
  }
  std::vector<std::future<leveldb::Status>> quiesce;
  for (const auto& [id, route] : routes->live) {
    quiesce.push_back(
        std::async(std::launch::async, [client = route.client, &path] {
          grpc::ClientContext context;
          context.set_deadline(std::chrono::system_clock::now() +
                               std::chrono::seconds(10));
          context.AddMetadata(std::string(kComputeReconcileRpcMetadata), path);
          DeleteFilesBatchPbReply reply;
          auto* stub = client->GetNextStub<kFileEnvRpcChannelCnt>();
          const auto status = stub->DeleteFilesBatchPb(
              &context, DeleteFilesBatchPbArg{}, &reply);
          if (!status.ok())
            return leveldb::Status::IOError("quiesce BlobFS proxy",
                                            status.error_message());
          return reply.status().empty()
                     ? leveldb::Status::OK()
                     : leveldb::Status::IOError("quiesce BlobFS proxy",
                                                reply.status());
        }));
  }
  for (auto& result : quiesce) {
    const auto status = result.get();
    if (!status.ok()) return status;
  }
  for (uint32_t partition = 0; partition < blobfs_layout_.partition_count;
       ++partition) {
    auto result = CallFileRpcSync_(
        "ReconcileDeadCompute", partition,
        &XzxzServiceTest::Stub::DeleteFilesBatchPb, DeleteFilesBatchPbArg{},
        kComputeReconcileRpcMetadata, path + " " + std::to_string(partition));
    if (!FileRpcReplyOk(result))
      return FileRpcTransportError("ReconcileDeadCompute", result);
    const auto& error = result->GetReplyConstRef().status();
    if (!error.empty())
      return leveldb::Status::IOError("ReconcileDeadCompute", error);
  }
  return leveldb::Status::OK();
}

leveldb::Status DistributedEnvClient::DrainDeadComputeFromStorage(
    uint32_t node_id, uint64_t boot_inc, const std::string& compute_ip,
    const std::string& hostnqn) {
  const auto& config = my_config::g_xz_config;
  const auto peer = proxy_ips_.find(node_id);
  if (peer == proxy_ips_.end() || peer->second != compute_ip ||
      !IsPrivateIPv4(compute_ip) ||
      hostnqn != BuildComputeHostNqn(node_id, boot_inc)) {
    return leveldb::Status::InvalidArgument("invalid compute drain binding",
                                            compute_ip);
  }
  auto status = FenceComputeInstance(node_id, boot_inc);
  if (!status.ok()) return status;

  std::map<std::string, uint64_t> targets;
  for (const auto& [name, ip] : config.GetStorageNodeIpMap()) {
    if (!IsPrivateIPv4(ip) ||
        my_config::LastOctetAfterPrefix(ip, config.GetClusterIpPrefix()) < 0) {
      return leveldb::Status::InvalidArgument("invalid storage drain endpoint",
                                              ip);
    }
    if (!xz_rdma::XzSockWrapper::ServerUnreachable(ip))
      targets.try_emplace(ip, 0);
  }
  if (targets.empty())
    return leveldb::Status::IOError("no live storage drain targets");

  try {
    StorageHostDrainClient drain;
    std::map<std::string, std::future<StorageDrainResult>> pending_drain;
    for (const auto& [ip, generation] : targets) {
      pending_drain.emplace(ip, std::async(std::launch::async, [&, ip = ip] {
                              StorageDrainResult result;
                              result.status = drain.DrainHost(
                                  ip, config.GetStorageDrainPort(), hostnqn,
                                  &result.target_gen, &result.error);
                              return result;
                            }));
    }
    for (auto& [ip, result] : pending_drain) {
      const auto ack = result.get();
      if (ack.status != StorageDrainStatus::kOk) {
        status =
            leveldb::Status::IOError("compute NVMe drain on " + ip, ack.error);
      }
      targets.at(ip) = ack.target_gen;
    }
    if (!status.ok()) return status;

    std::vector<std::future<leveldb::Status>> pending_retire;
    for (const auto& [ip, generation] : targets) {
      pending_retire.push_back(
          std::async(std::launch::async, [&, ip = ip, generation = generation] {
            uint64_t current_generation = 0;
            std::string error;
            if (!RetireComputeOnStorageTarget(ip, config.GetStorageDrainPort(),
                                              node_id, boot_inc, compute_ip,
                                              &current_generation, &error)) {
              return leveldb::Status::IOError("compute XzDK drain on " + ip,
                                              error);
            }
            if (current_generation != generation) {
              return leveldb::Status::Aborted(
                  "storage target generation changed", ip);
            }
            return leveldb::Status::OK();
          }));
    }
    for (auto& result : pending_retire) {
      const auto ack = result.get();
      if (!ack.ok()) status = ack;
    }
    if (!status.ok()) return status;
    const auto path = ComputeFenceZkPath(node_id, boot_inc);
    const auto drained = hostnqn + " " + compute_ip + " " +
                         std::to_string(boot_inc) + " drained";
    status = zk_client_->SetNodeDataSyncWithVersion(
        path, std::vector<char>(drained.begin(), drained.end()), 1, nullptr);
    if (status.IsAborted()) {
      std::string data;
      int32_t version;
      status = zk_client_->GetNodeDataSyncWithStat(path, &data, &version);
      if (status.ok() && (data != drained || version != 2)) {
        return leveldb::Status::Aborted("compute drain binding changed", path);
      }
    }
    if (!status.ok()) return status;
    return ReconcileDeadComputeObjects_(node_id, boot_inc);
  } catch (const std::exception& error) {
    return leveldb::Status::IOError("compute drain", error.what());
  }
}

std::shared_ptr<grpc_env_client_type> DistributedEnvClient::BlockAllocClient(
    bool refresh) {
  {
    std::lock_guard lock(block_router_mu_);
    if (!refresh && block_client_) return block_client_;
  }
  std::string address;
  auto status =
      zk_client_->GetNodeDataSync(kBlobfsProxyBlockAllocOwnerZkNode, &address);
  if (status.IsNotFound()) {
    if (!zk_client_
             ->GetNodeDataSync(kBlobfsProxyBlockAllocReadyZkNode, &address)
             .ok())
      return {};
    auto sep = address.find('|');
    if (sep == std::string::npos) return {};
    address.erase(0, sep + 1);
  } else if (!status.ok())
    return {};
  const auto port =
      ":" + std::to_string(my_config::g_xz_config.GetBlobfsProxyPort());
  if (std::none_of(
          proxy_ips_.begin(), proxy_ips_.end(),
          [&](const auto& entry) { return entry.second + port == address; }))
    return {};
  std::lock_guard lock(block_router_mu_);
  if (address != block_address_) {
    block_client_ = std::make_shared<grpc_env_client_type>(
        address, 1, std::vector<int>{}, "grpc_block_env", 50, 200);
    block_address_ = address;
  }
  return block_client_;
}

void DistributedEnvClient::BeginBlockRequest(uint64_t slot,
                                             uint64_t incarnation,
                                             BlockAllocRequestMetaPb* meta) {
  std::lock_guard lock(block_router_mu_);
  auto& window = block_requests_[{slot, incarnation}];
  if (window.last == UINT64_MAX)
    throw std::overflow_error("allocator request ID exhausted");
  meta->set_caller_node_id(allocator_identity_.physical_node_id);
  meta->set_caller_boot_id(allocator_identity_.boot_inc);
  meta->set_client_req_id(++window.last);
  window.pending.insert(window.last);
  meta->set_ack_req_id(*window.pending.begin() - 1);
}

void DistributedEnvClient::ConfirmBlockRequest(uint64_t slot,
                                               uint64_t incarnation,
                                               uint64_t id) {
  std::lock_guard lock(block_router_mu_);
  block_requests_.at({slot, incarnation}).pending.erase(id);
}

void DistributedEnvClient::SetAllocatorIdentity(
    leveldb::ProcessIdentity identity) {
  std::lock_guard lock(allocator_init_mu_);
  if (allocator_identity_ != identity) {
    if (allocator_identity_.boot_inc != 0) std::abort();
    allocator_identity_ = identity;
  }
  if (allocator_slots_initialized_) return;
  for (uint64_t slot = 0; slot < copy_cnt_; ++slot) {
    large_binary_file_allocator_client_for_each_copy_[slot]
        .InitializeGeneration(slot);
  }
  allocator_slots_initialized_ = true;
}

void DistributedEnvClient::RetireCommittedBlocks(std::vector<uint64_t>& blocks,
                                                 int which_copy,
                                                 uint64_t generation) {
  const uint64_t slot = which_copy >= 0 ? which_copy : GetWhichCopy();
  large_binary_file_allocator_client_for_each_copy_[slot].RetireCommittedBlocks(
      blocks, generation);
}

std::vector<BlockReturnExtent> DistributedEnvClient::GetBlockReturnExtents(
    std::vector<uint64_t> blocks, int which_copy, uint64_t generation) {
  const uint64_t slot = which_copy >= 0 ? which_copy : GetWhichCopy();
  auto& allocator = large_binary_file_allocator_client_for_each_copy_[slot];
  return allocator.GetReturnExtents(std::move(blocks), generation);
}

void DistributedEnvClient::ReturnBlockExtents(
    std::vector<BlockReturnExtent> extents, int which_copy) {
  const uint64_t slot = which_copy >= 0 ? which_copy : GetWhichCopy();
  large_binary_file_allocator_client_for_each_copy_[slot].QueueReturnExtents(
      std::move(extents));
}

namespace {

struct BlockRun {
  std::string* storage_node = nullptr;
  uint64_t offset = 0;
  uint64_t size = 0;
};

template <typename GetMeta, typename Visit>
inline bool ForEachCoalescedBlockRun(const std::vector<uint64_t>& blocks,
                                     const std::vector<uint64_t>& sizes,
                                     GetMeta get_meta, Visit visit) {
  BlockRun run;
  bool multiple = false;
  for (size_t i = 0; i < blocks.size(); ++i) {
    BlockRun next;
    get_meta(blocks[i], &next.storage_node, &next.offset);
    next.offset *= kBytesPreLogicBlock;
    next.size = sizes[i];
    if (run.storage_node == nullptr) {
      run = next;
    } else if (run.storage_node == next.storage_node &&
               run.offset + run.size == next.offset) {
      run.size += next.size;
    } else {
      visit(run, false, true);
      multiple = true;
      run = next;
    }
  }
  if (run.storage_node != nullptr) visit(run, true, multiple);
  return multiple;
}

}  // namespace

void DistributedEnvClient::ReadFromBlockAsync(
    uint64_t which_copy, const std::vector<uint64_t>& block_list,
    const std::vector<uint64_t>& size_in_byte_list, char* spdk_dma_buffer,
    my_signal::MySignal* sg) {
  if (block_list.empty()) {
    sg->Notify();
    return;
  }

  auto& allocator =
      large_binary_file_allocator_client_for_each_copy_[which_copy];
  auto& bdevs = bdevs_for_each_copy_[which_copy];
  char* buffer = spdk_dma_buffer;
  TEST_TD_RW_BK_W(auto get_block_meta_total_time =
                      std::chrono::microseconds::zero();)

  const bool multiple = ForEachCoalescedBlockRun(
      block_list, size_in_byte_list,
      [&](uint64_t block, std::string** storage_node, uint64_t* lba) {
        TEST_TD_RW_BK_W(auto start_time =
                            std::chrono::high_resolution_clock::now();)
        allocator.GetBlockMeta(block, storage_node, lba);
        TEST_TD_RW_BK_W(auto end_time =
                            std::chrono::high_resolution_clock::now();
                        get_block_meta_total_time +=
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time);)
      },
      [&](const BlockRun& run, [[maybe_unused]] bool last, bool multiple) {
        TEST_TD_RW_BK_W(if (last) {
          thread_safe_print::ThreadSafePrintLine(
              "XT4", get_block_meta_total_time.count(), block_list.size());
        })
        bdevs.BdevAtCore(*run.storage_node, GetRandomNvmfCore_())
            .ReadToRdmaBuffsrAsync(buffer, run.size, run.offset,
                                   multiple ? sg->RegisterSubSignal() : sg,
                                   nullptr, nullptr);
        leveldb::compaction_io_probe::AccXzRead(
            leveldb::compaction_io_probe::LbaIo(run.size), 0);
        buffer += run.size;
      });
  if (multiple) sg->Notify();
}

void DistributedEnvClient::WriteToCurrentCopyFromDmaBufferBlockAsync(
    uint64_t block, uint64_t size_in_byte, const char* dma_buffer,
    my_signal::MySignal* sg, int which_copy) {
  if (which_copy < 0) {
    which_copy = GetWhichCopy();
  }

  std::string* storage_node_name = nullptr;
  uint64_t lba_offset = 0;
  large_binary_file_allocator_client_for_each_copy_[which_copy].GetBlockMeta(
      block, &storage_node_name, &lba_offset);

  uint64_t aligned_size_in_byte =
      size_in_byte / kBytesPreLogicBlock * kBytesPreLogicBlock;
  if (size_in_byte % kBytesPreLogicBlock != 0) {
    aligned_size_in_byte += kBytesPreLogicBlock;
  }

  if (aligned_size_in_byte > 4096) {
    throw std::runtime_error("write too much");
  }

  bdevs_for_each_copy_[which_copy]
      .BdevAtCore(*storage_node_name, GetRandomNvmfCore_())
      .WriteAlignedFromRdmaBufferAsync(dma_buffer, aligned_size_in_byte,
                                       lba_offset * kBytesPreLogicBlock, sg);
  leveldb::compaction_io_probe::AccXzWrite(aligned_size_in_byte, 0);
}

void DistributedEnvClient::WriteToCurrentCopyFromDmaBufferBlockAsync(
    const std::vector<uint64_t>& block_list,
    const std::vector<uint64_t>& size_in_byte_list, const char* dma_buffer,
    my_signal::MySignal* sg, int which_copy) {
  if (block_list.empty()) {
    sg->Notify();
    return;
  }
  if (which_copy < 0) {
    which_copy = static_cast<int>(GetWhichCopy());
  }

  auto& allocator =
      large_binary_file_allocator_client_for_each_copy_[which_copy];
  auto& bdevs = bdevs_for_each_copy_[which_copy];
  const char* buffer = dma_buffer;
  const bool multiple = ForEachCoalescedBlockRun(
      block_list, size_in_byte_list,
      [&](uint64_t block, std::string** storage_node, uint64_t* lba) {
        allocator.GetBlockMeta(block, storage_node, lba);
      },
      [&](const BlockRun& run, bool last, bool multiple) {
        const uint64_t tail = run.size % kBytesPreLogicBlock;
        if (tail != 0 && !last) throw std::runtime_error("write size error");
        const uint64_t bytes =
            tail == 0 ? run.size : run.size + kBytesPreLogicBlock - tail;
        bdevs.BdevAtCore(*run.storage_node, GetRandomNvmfCore_())
            .WriteAlignedFromRdmaBufferAsync(
                buffer, bytes, run.offset,
                multiple ? sg->RegisterSubSignal() : sg);
        leveldb::compaction_io_probe::AccXzWrite(bytes, 0);
        buffer += run.size;
      });
  if (multiple) sg->Notify();
}

bool BdevBindToOneThread::IsInited() const { return channel != nullptr; }
uint64_t DistributedEnvClient::GetWhichCopy() const {
  return this_copy_.load(std::memory_order_relaxed);
}

void DistributedEnvClient::SetWhichCopy(uint64_t which_copy) {
  const uint64_t old_copy =
      this_copy_.exchange(which_copy, std::memory_order_acq_rel);
  if (old_copy != which_copy &&
      old_copy < large_binary_file_allocator_client_for_each_copy_.size()) {
    large_binary_file_allocator_client_for_each_copy_[old_copy]
        .DropLocalFreeBlocks();
  }
}

bool DistributedEnvClient::VerifySlotAllocatorContinuous(
    uint64_t slot, uint64_t* out_generation) {
  return slot < large_binary_file_allocator_client_for_each_copy_.size() &&
         large_binary_file_allocator_client_for_each_copy_[slot]
             .VerifyContinuousWithServer(slot, out_generation);
}

uint64_t DistributedEnvClient::GetStorageSlotGeneration(uint64_t slot) {
  const auto path = SlotReplaceZkPath(slot);
  std::string encoded;
  const auto status = zk_client_->GetNodeDataSync(path, &encoded);
  if (status.IsNotFound()) return 0;
  SlotReplaceRecord record;
  if (!status.ok() || !ParseSlotReplaceRecord(encoded, &record) ||
      record.slot != slot || record.state != "ready") {
    throw std::runtime_error("Cannot read ready storage generation: " + path);
  }
  return record.generation;
}

uint64_t DistributedEnvClient::GetAllocatorGeneration(uint64_t slot) {
  if (slot >= large_binary_file_allocator_client_for_each_copy_.size())
    return 0;
  return large_binary_file_allocator_client_for_each_copy_[slot]
      .AllocatorGeneration();
}

void DistributedEnvClient::StopReturningBlocks() {
  for (auto& allocator : large_binary_file_allocator_client_for_each_copy_) {
    allocator.StopReturningBlocks();
  }
}

uint64_t DistributedEnvClient::GetPoolIncarnation(int which_copy) const {
  const uint64_t slot =
      which_copy == -1 ? GetWhichCopy() : static_cast<uint64_t>(which_copy);
  if (slot >= large_binary_file_allocator_client_for_each_copy_.size()) {
    return 0;
  }
  return large_binary_file_allocator_client_for_each_copy_[slot]
      .PoolIncarnation();
}

leveldb::Status DistributedEnvClient::ReleaseGcVersionBlocks(
    uint64_t slot, uint64_t pool_incarnation, uint64_t vt_seq,
    const std::vector<uint64_t>& blocks, uint32_t batch_index,
    bool is_final_batch) {
  if (slot >= large_binary_file_allocator_client_for_each_copy_.size()) {
    return leveldb::Status::InvalidArgument("invalid GC pool");
  }
  return large_binary_file_allocator_client_for_each_copy_[slot]
      .ReleaseGcVersionBlocks(slot, pool_incarnation, vt_seq, blocks,
                              batch_index, is_final_batch);
}

leveldb::Status DistributedEnvClient::AuthorizeCommittedRetirement(
    uint64_t slot, uint32_t node) {
  AuthorizeCommittedRetirementPbArg arg;
  arg.set_slot(slot);
  arg.set_node_id(node);
  arg.set_pool_incarnation(GetPoolIncarnation(slot));
  AuthorizeCommittedRetirementPbReply reply;
  return CallBlockAllocRpc(
      &XzxzServiceTest::Stub::AuthorizeCommittedRetirementPb, arg, reply);
}

bool DistributedEnvClient::ResetSlotAllocatorServer(uint64_t slot) {
  if (slot >= copy_cnt_) return false;
  std::string encoded;
  SlotReplaceRecord record;
  if (!zk_client_->GetNodeDataSync(SlotReplaceZkPath(slot), &encoded).ok() ||
      !ParseSlotReplaceRecord(encoded, &record) || record.slot != slot ||
      record.state != "ready" || !record.generation ||
      !SlotReplacementMatchesNames(record.members,
                                   storage_node_names_for_each_copy_[slot]))
    return false;
  ResetSlotAllocatorPbArg arg;
  arg.set_slot(slot);
  arg.set_storage_generation(record.generation);
  const auto canonical = FormatSlotReplaceRecord(record);
  unsigned char hash[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(canonical.data()),
         canonical.size(), hash);
  constexpr char hex[] = "0123456789abcdef";
  std::string digest;
  for (auto byte : hash) {
    digest.push_back(hex[byte >> 4]);
    digest.push_back(hex[byte & 15]);
  }
  arg.set_members_digest(digest);
  auto& allocator = large_binary_file_allocator_client_for_each_copy_[slot];
  {
    std::lock_guard lock(*allocator.m_);
    arg.set_expected_generation(allocator.allocator_generation_);
    arg.set_expected_incarnation(allocator.pool_incarnation_);
  }
  ResetSlotAllocatorPbReply reply;
  if (!CallBlockAllocRpc(&XzxzServiceTest::Stub::ResetSlotAllocatorPb, arg,
                         reply)
           .ok() ||
      !reply.ok())
    return false;
  const bool advanced =
      reply.new_generation() == arg.expected_generation() + 1 &&
      reply.new_incarnation() == arg.expected_incarnation() + 1;
  const bool installed = reply.new_generation() == arg.expected_generation() &&
                         reply.new_incarnation() == arg.expected_incarnation();
  if (!advanced && !installed) return false;
  try {
    allocator.ReloadFromZk(slot, zk_client_);
  } catch (const std::exception& error) {
    thread_safe_print::ThreadSafePrintLineToStdErr("slot reset reload: ",
                                                   error.what());
    return false;
  }
  return allocator.AllocatorGeneration() == reply.new_generation() &&
         allocator.PoolIncarnation() == reply.new_incarnation();
}

leveldb::Status DistributedEnvClient::IsolateDeadProcessGrants(
    uint64_t slot, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
    std::vector<uint64_t>* candidates) {
  IsolateDeadProcessGrantsPbArg arg;
  arg.set_slot(slot);
  arg.set_pool_incarnation(pool_incarnation);
  EncodeProcessIdentity(dead, arg.mutable_dead_identity());
  IsolateDeadProcessGrantsPbReply reply;
  auto status = CallBlockAllocRpc(
      &XzxzServiceTest::Stub::IsolateDeadProcessGrantsPb, arg, reply);
  if (!status.ok()) return status;
  candidates->assign(reply.candidate_blocks().begin(),
                     reply.candidate_blocks().end());
  return leveldb::Status::OK();
}

leveldb::Status DistributedEnvClient::ReclaimDeadProcessBlocks(
    uint64_t slot, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
    const std::vector<uint64_t>& unused) {
  ReclaimDeadProcessBlocksPbArg arg;
  arg.set_slot(slot);
  arg.set_pool_incarnation(pool_incarnation);
  EncodeProcessIdentity(dead, arg.mutable_dead_identity());
  arg.mutable_unused_blocks()->Assign(unused.begin(), unused.end());
  ReclaimDeadProcessBlocksPbReply reply;
  return CallBlockAllocRpc(&XzxzServiceTest::Stub::ReclaimDeadProcessBlocksPb,
                           arg, reply);
}

uint64_t DistributedEnvClient::GetDataBlockCount(int which_copy) const {
  const uint64_t slot =
      which_copy == -1 ? GetWhichCopy() : static_cast<uint64_t>(which_copy);
  if (slot >= large_binary_file_allocator_client_for_each_copy_.size()) {
    return 0;
  }
  return large_binary_file_allocator_client_for_each_copy_[slot].BlockCount();
}

void DistributedEnvClient::ReloadSlotAllocator(uint64_t slot) {
  if (slot >= large_binary_file_allocator_client_for_each_copy_.size()) {
    return;
  }
  large_binary_file_allocator_client_for_each_copy_[slot].ReloadFromZk(
      slot, zk_client_);
}

void DistributedEnvClient::FailSlotIoWithoutDetach(uint64_t slot,
                                                   bool wait_nvme) {
  thread_safe_print::FaTs("fail_slot_enter", " slot=", slot,
                          " wait_nvme=", wait_nvme ? 1 : 0,
                          " waits=", CountXzdkIoWaits());
  if (slot >= storage_node_names_for_each_copy_.size()) {
    thread_safe_print::FaTs("fail_slot_done", " slot=", slot, " skipped=1");
    return;
  }
  const auto& ip_map = my_config::g_xz_config.GetStorageNodeIpMap();
  std::vector<std::string> slot_ips;
  for (const auto& name : storage_node_names_for_each_copy_[slot]) {
    const auto ip = ip_map.find(name);
    if (ip != ip_map.end() && std::find(slot_ips.begin(), slot_ips.end(),
                                        ip->second) == slot_ips.end()) {
      slot_ips.push_back(ip->second);
    }
  }
  const bool has_xzdk = XzDK::RetireProcessPeers(slot_ips);
  for (const auto& ip : slot_ips) FailXzdkIoWaitsToServer(ip);
  if (has_xzdk) {
    const auto& config = my_config::g_xz_config;
    NotifyStorageRetireClient(
        slot_ips, config.GetStorageDrainPort(),
        config.GetClusterIpPrefix() + std::to_string(GetWhoAmI()));
  }
  thread_safe_print::FaTs("fail_slot_xzdk_done", " slot=", slot,
                          " waits=", CountXzdkIoWaits());
  // This thread's GetClient map only. Compaction threads drop in
  // ~DataBlockIteratorWithXzDk after FailNotify so they can FreeMemory.
  DropUnreachableClients();
  thread_safe_print::FaTs("fail_slot_drop_clients_done", " slot=", slot);
  if (nvmf_host_core_list_.empty()) {
    thread_safe_print::FaTs("fail_slot_done", " slot=", slot, " nvme=0");
    return;
  }
  const int core = nvmf_host_core_list_[0];
  thread_safe_print::FaTs("fail_slot_nvme_enter", " slot=", slot,
                          " wait=", wait_nvme ? 1 : 0,
                          " host_cores=", nvmf_host_core_list_.size());
  std::unordered_set<std::string> ctrlrs;
  for (const auto& name : storage_node_names_for_each_copy_[slot]) {
    const std::string ctrlr = NvmeCtrlrNameFromNs(name);
    if (!ctrlrs.insert(ctrlr).second) {
      continue;
    }
    if (wait_nvme) {
      FailNvmeBdevIoWithoutDetachSync(ctrlr, core);
    } else {
      FailNvmeBdevIoWithoutDetachAsync(ctrlr, core);
    }
  }
  thread_safe_print::FaTs("fail_slot_nvme_done", " slot=", slot,
                          " wait=", wait_nvme ? 1 : 0);
  thread_safe_print::FaTs("fail_slot_done", " slot=", slot,
                          " wait_nvme=", wait_nvme ? 1 : 0,
                          " waits=", CountXzdkIoWaits());
}

void DistributedEnvClient::AbortIoToStorageIp(const std::string& old_ip) {
  if (old_ip.empty()) {
    return;
  }
  const bool has_xzdk = XzDK::RetireProcessPeers({old_ip});
  FailXzdkIoWaitsToServer(old_ip);
  if (has_xzdk) {
    const auto& config = my_config::g_xz_config;
    NotifyStorageRetireClient(
        {old_ip}, config.GetStorageDrainPort(),
        config.GetClusterIpPrefix() + std::to_string(GetWhoAmI()));
  }
  DropUnreachableClients();
}

void DistributedEnvClient::AbortCompactionXzdkIo() {
  FailXzdkCompactionIoWaits();
}

void DistributedEnvClient::FailSlotIoOnFileEnv(uint64_t slot) {
  thread_safe_print::FaTs("fail_slot_fileenv_enter", " slot=", slot);
  const auto routes = std::atomic_load(&proxy_routes_);
  if (!routes || routes->live.empty()) {
    thread_safe_print::FaTs("fail_slot_fileenv_done", " slot=", slot,
                            " skipped=1");
    return;
  }
  SetStorageFrozenArg arg;
  arg.set_frozen(true);
  arg.set_fail_io_slot(static_cast<int32_t>(slot));
  XzGrpcAttemptOptions opts;
  opts.deadline = std::chrono::system_clock::now() + std::chrono::seconds(10);
  std::vector<
      std::unique_ptr<AsyncClientCallBaseWithType<SetStorageFrozenReply>>>
      calls;
  calls.reserve(routes->live.size());
  for (const auto& entry : routes->live) {
    calls.push_back(
        entry.second.client
            ->CallAsync<SetStorageFrozenArg, SetStorageFrozenReply>(
                &XzxzServiceTest::Stub::PrepareAsyncSetStorageFrozen, arg,
                nullptr, nullptr, opts));
  }
  auto member = routes->live.begin();
  for (const auto& ret : calls) {
    ret->Wait();
    if (!ret->GetStatus()->ok()) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "storage_failover file_env fail_io slot=", slot,
          " node=", member->first, " ", ret->GetStatus()->error_message());
    }
    ++member;
  }
  thread_safe_print::FaTs("fail_slot_fileenv_done", " slot=", slot);
}

bool DistributedEnvClient::RebindDeadStorageSlot(
    uint64_t slot, const std::vector<SlotMemberReplace>& members) {
  if (slot >= storage_node_names_for_each_copy_.size() ||
      !SlotReplacementMatchesNames(members,
                                   storage_node_names_for_each_copy_[slot])) {
    return false;
  }
  std::lock_guard lock(storage_rebind_mu_);
  meta_writebacks_.Drain(slot);
  delete_hints_.ClearSlot(slot);
  auto& config = my_config::g_xz_config;
  const auto& ips = config.GetStorageNodeIpMap();
  for (const auto& member : members) {
    XzDK::ReadmitStoragePeer(member.new_ip, config.GetXzOtherSockPort());
  }
  if (!nvmf_host_core_list_.empty()) {
    for (const auto& member : members) {
      const auto pending = pending_storage_ips_.find(member.bdev_name);
      const auto& attached_ip = pending == pending_storage_ips_.end()
                                    ? ips.at(member.bdev_name)
                                    : pending->second;
      if (!RebindStorageMember_(slot, member, attached_ip)) return false;
    }
  }
  config.ReplaceStorageNodeIps(SlotReplacementIpUpdates(members));
  for (const auto& member : members) {
    pending_storage_ips_.erase(member.bdev_name);
    DropClientOnCores(member.old_ip, config.GetXzOtherSockPort(),
                      nvmf_host_core_list_);
  }
  return true;
}

bool DistributedEnvClient::RebindStorageMember_(
    uint64_t slot, const SlotMemberReplace& member,
    const std::string& attached_ip) {
  const auto& ns = member.bdev_name;
  const int core0 = nvmf_host_core_list_.front();
  auto& bindings = bdevs_for_each_copy_[slot];
  if (attached_ip != member.new_ip) {
    if (attached_ip != member.old_ip) return false;
    FailNvmeBdevIoWithoutDetachSync(ns, core0);
    for (int core : nvmf_host_core_list_) {
      auto* binding = bindings.Find(ns, core);
      if (binding == nullptr || binding->desc == nullptr) continue;
      RunOnCoreSync(core, [&] {
        SpdkAbortNvmeBdevRetryIosOnCurrentThread(binding->desc);
        if (binding->channel != nullptr) spdk_put_io_channel(binding->channel);
        spdk_bdev_close(binding->desc);
        binding->desc = nullptr;
        binding->channel = nullptr;
      });
    }
    const auto ctrlr = NvmeCtrlrNameFromNs(ns);
    if (DetachNvmeControllerSync(ctrlr, attached_ip, member.trsvcid, member.nqn,
                                 core0) != 0 ||
        AttachNvmeControllerSync(ctrlr, member.new_ip, member.trsvcid,
                                 member.nqn, core0, compute_hostnqn_) != 0) {
      return false;
    }
    pending_storage_ips_.emplace(ns, member.new_ip);
  }
  if (WaitForBdevByName(ns, core0) != 0) return false;
  for (int core : nvmf_host_core_list_) {
    const auto* binding = bindings.Find(ns, core);
    if (binding != nullptr && binding->desc != nullptr &&
        binding->channel != nullptr) {
      continue;
    }
    spdk_bdev_desc* desc = nullptr;
    spdk_io_channel* channel = nullptr;
    if (!OpenBdevAndChannelOnCore(
            core, ns, [](enum spdk_bdev_event_type, spdk_bdev*, void*) {},
            &desc, &channel)) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica reopen failed ns=", ns, " core=", core);
      return false;
    }
    bindings.Add(ns, core, channel, desc);
    thread_safe_print::ThreadSafePrintLine("add_replica reopen ns=", ns,
                                           " core=", core, " desc=", desc);
  }
  return true;
}

bool DistributedEnvClient::CallFileEnvAddReplica(
    uint64_t slot, const std::vector<SlotMemberReplace>& members,
    const std::atomic<bool>* abort_flag) {
  using namespace std::chrono_literals;
  const auto aborted = [abort_flag] {
    return abort_flag != nullptr && abort_flag->load(std::memory_order_acquire);
  };
  if (aborted() || slot >= copy_cnt_ ||
      slot >= storage_node_names_for_each_copy_.size() ||
      blobfs_layout_.partition_count == 0 ||
      !SlotReplacementMatchesNames(members,
                                   storage_node_names_for_each_copy_[slot])) {
    return false;
  }
  const auto path = SlotReplaceZkPath(slot);
  const auto ensured = zk_client_->EnsureParentPaths(
      {kZkRootNode + kBlobfsProxySlotReplaceZkNode});
  auto check_zk = [&](const leveldb::Status& status, const std::string& name) {
    if (status.ok()) return true;
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica fileenv ZooKeeper ", name, ": ", status.ToString());
    return false;
  };
  if (!check_zk(ensured, kBlobfsProxySlotReplaceZkNode)) return false;

  std::string previous;
  int32_t version = -1;
  const auto read =
      zk_client_->GetNodeDataSyncWithStat(path, &previous, &version);
  SlotReplaceRecord previous_record;
  if (!read.IsNotFound()) {
    if (!check_zk(read, path)) return false;
    if (!ParseSlotReplaceRecord(previous, &previous_record) ||
        previous_record.slot != slot) {
      return false;
    }
  }

  const auto selected =
      SelectSlotReplacementGeneration(previous_record, members);
  if (!selected) {
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica fileenv conflicting or exhausted replacement slot=", slot);
    return false;
  }
  const uint64_t generation = *selected;
  SlotReplaceRecord record{slot, generation, "rebuilding", members};
  if (generation == previous_record.generation) {
    if (previous_record.state == "ready") return !aborted();
  } else {
    const auto encoded = FormatSlotReplaceRecord(record);
    const auto published =
        read.IsNotFound()
            ? zk_client_->CreateNodeSyncWithStat(path, encoded, &version)
            : zk_client_->SetNodeDataSyncWithVersion(
                  path, std::vector<char>(encoded.begin(), encoded.end()),
                  version, &version);
    if (!check_zk(published, path)) return false;
  }

  AddReplicaArg arg;
  arg.set_slot(static_cast<int32_t>(slot));
  for (const auto& member : members) {
    auto* replacement = arg.add_members();
    replacement->set_bdev_name(member.bdev_name);
    replacement->set_old_storage_ip(member.old_ip);
    replacement->set_new_storage_ip(member.new_ip);
    replacement->set_nqn(member.nqn);
    replacement->set_trsvcid(member.trsvcid);
  }
  const auto deadline = std::chrono::steady_clock::now() + 120s;
  XzGrpcAttemptOptions opts;
  opts.deadline = std::chrono::system_clock::now() + 120s;

  std::map<uint32_t,
           std::unique_ptr<AsyncClientCallBaseWithType<AddReplicaReply>>>
      calls;
  std::vector<uint32_t> unconfirmed;
  bool failed = false;
  bool all_ready = false;
  while (!aborted() && std::chrono::steady_clock::now() < deadline) {
    unconfirmed.clear();
    for (uint32_t p = 0; p < blobfs_layout_.partition_count; ++p) {
      if (aborted()) break;
      std::string marker;
      const auto ready_path = BlobfsPoolReadyZkPath(slot, p);
      const auto status = zk_client_->GetNodeDataSync(ready_path, &marker);
      if (!status.IsNotFound() && !check_zk(status, ready_path)) {
        failed = true;
        break;
      }
      if (status.IsNotFound() ||
          !PoolReadyMatchesGeneration(marker, generation)) {
        unconfirmed.push_back(p);
      }
    }
    if (failed || aborted()) break;

    for (const auto& [node, call] : calls) {
      if (!call->IsDone()) continue;
      const auto& status = *call->GetStatus();
      const auto& error = status.ok() ? call->GetReplyConstRef().error()
                                      : status.error_message();
      if (!status.ok() || !error.empty()) {
        thread_safe_print::ThreadSafePrintLineToAllert(
            "add_replica fileenv node=", node,
            " grpc_code=", static_cast<int>(status.error_code()),
            " error=", error);
        failed = true;
        break;
      }
    }
    if (failed || aborted()) break;
    if (unconfirmed.empty()) {
      all_ready = true;
      break;
    }

    const auto routes = std::atomic_load(&proxy_routes_);
    if (routes) {
      for (const auto partition : unconfirmed) {
        if (aborted()) break;
        const auto& route = routes->partitions[partition];
        if (!route.client || calls.count(route.node_id)) continue;
        calls.emplace(route.node_id,
                      route.client->CallAsync<AddReplicaArg, AddReplicaReply>(
                          &XzxzServiceTest::Stub::PrepareAsyncAddReplica, arg,
                          nullptr, nullptr, opts));
      }
    }
    std::this_thread::sleep_until(
        std::min(deadline, std::chrono::steady_clock::now() + 10ms));
  }
  for (const auto& [node, call] : calls) {
    if (!call->IsDone()) call->TryCancel();
  }
  for (const auto& [node, call] : calls) call->Wait();
  if (failed || aborted()) return false;
  if (!all_ready) {
    std::string pending;
    for (const auto p : unconfirmed) pending += " " + std::to_string(p);
    thread_safe_print::ThreadSafePrintLineToAllert(
        "add_replica fileenv timed out slot=", slot, " gen=", generation,
        " unconfirmed partitions:", pending);
    return false;
  }

  record.state = "ready";
  const auto completed = FormatSlotReplaceRecord(record);
  if (aborted() ||
      !check_zk(zk_client_->SetNodeDataSyncWithVersion(
                    path, std::vector<char>(completed.begin(), completed.end()),
                    version, nullptr),
                path)) {
    return false;
  }
  thread_safe_print::ThreadSafePrintLine(
      "FA_TS tag=fileenv_slot_replace_ready realtime_ns=" +
      std::to_string(thread_safe_print::FaRealtimeNs()) +
      " slot=" + std::to_string(slot) + " gen=" + std::to_string(generation));
  return !aborted();
}

leveldb::Status DistributedEnvClient::GetChildrenSync(
    uint64_t which_copy, std::vector<std::string>& child_list) {
#ifdef ELSMTREE_BLOB_META
  const BlobMetaLatencyScope timer(
      [which_copy](uint64_t ns) {
        BlobMetaLatency::Get().RecordReadForCopy(which_copy, ns, false);
      },
      !BlobMetaReadSuppressed());
#endif
  std::vector<std::string> files;
  for (uint32_t partition = 0; partition < blobfs_layout_.partition_count;
       ++partition) {
    std::vector<std::string> children;
    const auto status = zk_client_->GetChildrenOfNodeSync(
        BlobfsPartitionRootZkPath(which_copy, partition), children);
    if (!status.ok()) return status;
    files.insert(files.end(), std::make_move_iterator(children.begin()),
                 std::make_move_iterator(children.end()));
  }
  child_list = std::move(files);
  return leveldb::Status::OK();
}

void DistributedEnvClient::CheckBlockMeta(uint64_t which_copy, uint64_t block,
                                          std::string*& storage_node_name,
                                          uint64_t& lba_offset) {
  large_binary_file_allocator_client_for_each_copy_[which_copy].GetBlockMeta(
      block, &storage_node_name, &lba_offset);
}

}  // namespace spdk_env
