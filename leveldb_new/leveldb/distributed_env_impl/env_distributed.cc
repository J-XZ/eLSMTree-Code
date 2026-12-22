#include "db/filename.h"
#include "distributed_env_impl/spdk_file.h"
#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/zookeeper_client.h"
#include "distributed_env_util/const_value.h"
#include "distributed_env_util/distributed_env_app.h"
#include "distributed_env_util/distributed_env_client.h"
#include "distributed_env_util/xz_rpc.h"
#include "distributed_env_util/xz_wait_simple_rpc.h"
#include "leveldb/env.h"
#include "leveldb/status.h"
#include "leveldb/table.h"
#include "leveldb/table_builder.h"
#include "my_signal.h"
#include "mytest/my_config.h"
#include "table/format.h"
#include "thread_safe_printx.h"
#include <cassert>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <utility>
#include <vector>
#include <zookeeper/recordio.h>

namespace my_config {

const int kZookeeperReceiveTimeout =
    spdk_env::ZookeeperClient::kZkRequestedTimeoutMs;

// Placeholder only. Callers must pass a readable JSON path (-p
// kConfigJsonPath).
const std::string kNvmfJsonConfig = kUnsetFilePath;
}  // namespace my_config

namespace leveldb {

std::string
    g_zookeeper_server_host;  // leftover; SpdkApp uses GetZookeeperServerHost()
int g_zookeeper_receive_timeout = my_config::kZookeeperReceiveTimeout;
std::string g_nvmf_config = my_config::kNvmfJsonConfig;

std::vector<int> g_nvmf_host_cpu_cores;
std::vector<int> g_xzdk_reactor_cores;

namespace env_main {

namespace {

template <template <typename> class File, typename Interface>
Status OpenReadableFile(spdk_env::DistributedEnvClient* client, uint64_t slot,
                        const std::string& fname, Interface** result) {
  *result = nullptr;
  spdk_env::BlobfsDistributedFileMeta meta;
  auto status = client->GetFileMetaSync(slot, fname, meta);
  if (!status.ok()) return status;
  *result = new File<spdk_env::DistributedEnvClient>(std::move(meta), client);
  return Status::OK();
}

inline Status OpenWritableFile(spdk_env::DistributedEnvClient* client,
                               uint64_t slot, const std::string& name,
                               uint64_t file_size_mb, bool create_new,
                               WritableFile** result,
                               const ProcessIdentity* writer = nullptr) {
  *result = nullptr;
  spdk_env::BlobfsDistributedFileMeta file_meta;
  auto status = client->OpenOrCreateWritableFileSync(
      name, slot, file_size_mb, &file_meta, create_new, writer);
  if (!status.ok()) return status;
  uint64_t file_number;
  FileType file_type;
  if (ParseFileName(std::string(spdk_env::CanonicalBlobfsBasename(name)),
                    &file_number, &file_type) &&
      file_type == kDescriptorFile) {
    *result = new BufferedSpdkManifestFile(std::move(file_meta), client);
  } else {
    *result = new SpdkWritableFile(std::move(file_meta), client);
  }
  return Status::OK();
}

inline Status LookupFileSize(spdk_env::DistributedEnvClient* client,
                             uint64_t slot, const std::string& fname,
                             uint64_t* file_size) {
  spdk_env::BlobfsDistributedFileMeta meta;
  auto status = client->GetFileMetaSync(slot, fname, meta);
  if (status.ok()) *file_size = meta.GetCurrentUsedSize();
  return status;
}

inline void AllocateCopyDestination(
    spdk_env::DistributedEnvClient* client, uint64_t which_block,
    uint64_t from_copy, uint64_t to_copy, uint64_t* ret_block,
    std::vector<std::string*>& from_storage_node_name_list,
    std::vector<uint64_t>& from_lba_offset_list,
    std::vector<std::string*>& to_storage_node_name_list,
    std::vector<uint64_t>& to_lba_offset_list, uint64_t* generation) {
  *ret_block = client->AllocateBlockInCurrentCopySync(to_copy, generation);
  std::string* storage_node_name1 = nullptr;
  uint64_t lba_offset1 = 0;
  client->CheckBlockMeta(from_copy, which_block, storage_node_name1,
                         lba_offset1);
  from_storage_node_name_list.push_back(storage_node_name1);
  from_lba_offset_list.push_back(lba_offset1);
  std::string* storage_node_name2 = nullptr;
  uint64_t lba_offset2 = 0;
  client->CheckBlockMeta(to_copy, *ret_block, storage_node_name2, lba_offset2);
  to_storage_node_name_list.push_back(storage_node_name2);
  to_lba_offset_list.push_back(lba_offset2);
}

}  // namespace

class DistributedEnvMain : public leveldb::Env {
 public:
  explicit DistributedEnvMain(spdk_env::DistributedEnvClient* client)
      : distributed_env_client(client) {}

  uint64_t GetStorageSlotGeneration(uint64_t slot) override {
    return distributed_env_client->GetStorageSlotGeneration(slot);
  }
  uint64_t GetAllocatorGeneration(uint64_t slot) override {
    return distributed_env_client->GetAllocatorGeneration(slot);
  }
  leveldb::Status IsolateDeadProcessGrants(
      uint64_t slot, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
      std::vector<uint64_t>* candidates) override {
    return distributed_env_client->IsolateDeadProcessGrants(
        slot, pool_incarnation, dead, candidates);
  }
  leveldb::Status ReclaimDeadProcessBlocks(
      uint64_t slot, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
      const std::vector<uint64_t>& unused) override {
    return distributed_env_client->ReclaimDeadProcessBlocks(
        slot, pool_incarnation, dead, unused);
  }
  void StopReturningBlocks() override {
    distributed_env_client->StopReturningBlocks();
  }

  uint64_t GetPoolIncarnation(int which_copy = -1) const override {
    return distributed_env_client->GetPoolIncarnation(which_copy);
  }
  Status ReleaseGcVersionBlocks(uint64_t slot, uint64_t pool_incarnation,
                                uint64_t vt_seq,
                                const std::vector<uint64_t>& blocks,
                                uint32_t batch_index,
                                bool is_final_batch) override {
    return distributed_env_client->ReleaseGcVersionBlocks(
        slot, pool_incarnation, vt_seq, blocks, batch_index, is_final_batch);
  }
  spdk_env::ZookeeperClient* GetZookeeperClient() const override {
    return distributed_env_client->GetZookeeperClient();
  }
  uint64_t GetDataBlockCount(int which_copy = -1) const override {
    return distributed_env_client->GetDataBlockCount(which_copy);
  }
  ProcessIdentity ComputeIdentity() const override {
    return distributed_env_client->ComputeIdentity();
  }
  std::string ComputeHostNqn() const override {
    return distributed_env_client->ComputeHostNqn();
  }
  Status VerifyComputeBinding(uint32_t node, uint64_t boot,
                              const std::string& ip) const override {
    return distributed_env_client->VerifyComputeBinding(node, boot, ip);
  }
  Status FenceComputeInstance(uint32_t node, uint64_t boot) override {
    return distributed_env_client->FenceComputeInstance(node, boot);
  }
  Status DrainDeadComputeFromStorage(uint32_t node, uint64_t boot,
                                     const std::string& ip,
                                     const std::string& hostnqn) override {
    return distributed_env_client->DrainDeadComputeFromStorage(node, boot, ip,
                                                               hostnqn);
  }
  void SetAllocatorIdentity(ProcessIdentity identity) override {
    distributed_env_client->SetAllocatorIdentity(identity);
  }
  void RetireCommittedDataBlocks(std::vector<uint64_t>& blocks, int slot,
                                 uint64_t generation) override {
    distributed_env_client->RetireCommittedBlocks(blocks, slot, generation);
  }
  void AuthorizeCommittedRetirement(uint64_t slot, uint32_t node) override {
    const auto status =
        distributed_env_client->AuthorizeCommittedRetirement(slot, node);
    if (!status.ok()) {
      thread_safe_print::ThreadSafePrintLineToStdErr(
          "AuthorizeCommittedRetirement failed: ", status.ToString());
    }
  }
  std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
      std::vector<uint64_t> blocks, int slot, uint64_t generation) override {
    return distributed_env_client->GetBlockReturnExtents(std::move(blocks),
                                                         slot, generation);
  }
  void ReturnDataBlockExtents(std::vector<spdk_env::BlockReturnExtent> extents,
                              int slot) override {
    distributed_env_client->ReturnBlockExtents(std::move(extents), slot);
  }
  bool SupportsDeferredBlobPublish() const override { return true; }
  Status PublishFileMetasBatch(
      const std::vector<spdk_env::BlobfsDistributedFileMeta*>& files) override {
    return distributed_env_client->PublishFileMetasMultiSync(files);
  }
  Status RemoveDeferredBlob(
      const spdk_env::BlobfsDistributedFileMeta& meta) override {
    return distributed_env_client->DeleteDeferredBlobSync(meta);
  }

  Status RemoveFile(const std::string& fname) override {
    return RemoveFile(fname, GetWhichCopy());
  }

  Status RemoveFiles(const std::vector<std::string>& fnames,
                     std::vector<Status>* statuses = nullptr) override {
    return distributed_env_client->DeleteFilesInGivenCopySync(
        fnames, GetWhichCopy(), statuses);
  }

  Status RemoveFile(const std::string& fname, uint64_t which_copy) override {
    return distributed_env_client->DeleteFileInGivenCopySync(fname, which_copy);
  }

  Status NewSequentialFile(const std::string& fname,
                           SequentialFile** result) override {
    return OpenReadableFile<SpdkSequentialFile>(distributed_env_client,
                                                GetWhichCopy(), fname, result);
  }

  static Status WritableMetaStatus(
      const spdk_env::BlobfsDistributedFileMeta& file_meta,
      const std::string& fname) {
    if (file_meta.HasCompleteBlobfsMeta() && file_meta.GetWhichCopy() >= 0) {
      return Status::OK();
    }
    return Status::IOError(
        fname,
        "empty blobfs meta size=" + std::to_string(file_meta.GetFileSize()) +
            " clusters=" + std::to_string(file_meta.GetClusterList().size()) +
            " storage=" + file_meta.GetStorageNodeName());
  }

  Status NewRandomAccessFile(const std::string& fname,
                             RandomAccessFile** result,
                             int which_copy) override {
    return OpenReadableFile<SpdkRandomAccessFile>(
        distributed_env_client, which_copy < 0 ? GetWhichCopy() : which_copy,
        fname, result);
  }

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    const std::string name(spdk_env::CanonicalBlobfsBasename(fname));
    return OpenWritableFile(distributed_env_client, GetWhichCopy(), name, 0,
                            false, result);
  }

  Status NewWritableFileWithEasyFileName(
      const std::string& fname, WritableFile** result, uint64_t file_size_mb,
      bool create_new, const ProcessIdentity* writer) override {
    return OpenWritableFile(distributed_env_client,
                            distributed_env_client->GetWhichCopy(), fname,
                            file_size_mb, create_new, result, writer);
  }

  Status NewWritableFile(spdk_env::BlobfsDistributedFileMeta* blob_meta,
                         WritableFile** result) override {
    *result = nullptr;
    Status s = WritableMetaStatus(*blob_meta, blob_meta->GetFileName());
    if (!s.ok()) {
      return s;
    }
    *result =
        new SpdkWritableFile(std::move(*blob_meta), distributed_env_client);
    return Status::OK();
  }

  Status FileExists(const std::string& fname) override {
    spdk_env::BlobfsDistributedFileMeta meta;
    return distributed_env_client->GetFileMetaSync(GetWhichCopy(), fname, meta);
  }

  Status GetChildren(const std::string& /*dir*/,
                     std::vector<std::string>* result) override {
    return distributed_env_client->GetChildrenSync(GetWhichCopy(), *result);
  }

  Status CreateDir(const std::string& /*dirname*/) override {
    return Status::OK();
  }

  Status RemoveDir(const std::string& dirname) override {
    return Status::NotSupported("RemoveDir", dirname);
  }

  Status GetFileSize(const std::string& fname, uint64_t* file_size) override {
    return LookupFileSize(distributed_env_client, GetWhichCopy(), fname,
                          file_size);
  }

  Status RenameFile(const std::string&, const std::string&) override {
    return Status::NotSupported("distributed RenameFile");
  }

  Status LockFile(const std::string& /*fname*/, FileLock** /*lock*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "LockFile for env_main not implemented");
    return {};
  }

  Status UnlockFile(FileLock* /*lock*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "UnlockFile for env_main not implemented");
    return {};
  }

  void Schedule(void (* /*function*/)(void* arg), void* /*arg*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "Schedule for env_main not implemented");
  }

  void StartThread(void (* /*function*/)(void* arg), void* /*arg*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "StartThread for env_main not implemented");
  }

  Status GetTestDirectory(std::string* /*path*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "GetTestDirectory for env_main not implemented");
    return Status::OK();
  }

  Status NewLogger(const std::string& /*fname*/, Logger** /*result*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "NewLogger for env_main not implemented");
    return Status::OK();
  }

  uint64_t NowMicros() override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "NowMicros for env_main not implemented");
    return 0;
  }

  void SleepForMicroseconds(int /*micros*/) override {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "SleepForMicroseconds for env_main not implemented");
  }

  void AllocateDataBlock(uint64_t block_cnt, std::vector<uint64_t>& ret,
                         int which_copy) override {
    if (block_cnt == 0) {
      ret.clear();
      return;
    }
    ret = distributed_env_client->AllocateBlocksInCurrentCopySync(block_cnt,
                                                                  which_copy);
  }

  void SetWhichCopy(uint64_t which_copy) override {
    distributed_env_client->SetWhichCopy(which_copy);
  }

  int GetWhichCopy() const override {
    return static_cast<int>(distributed_env_client->GetWhichCopy());
  }

  void FailSlotIoWithoutDetach(uint64_t slot, bool wait_nvme) override {
    distributed_env_client->FailSlotIoWithoutDetach(slot, wait_nvme);
  }

  void FailSlotIoOnFileEnv(uint64_t slot) override {
    distributed_env_client->FailSlotIoOnFileEnv(slot);
  }

  void AbortFileEnvRetries(bool abort) override {
    distributed_env_client->AbortFileEnvRetries(abort);
  }

  void AbortIoToStorageIp(const std::string& old_ip) override {
    distributed_env_client->AbortIoToStorageIp(old_ip);
  }

  void AbortCompactionXzdkIo() override {
    distributed_env_client->AbortCompactionXzdkIo();
  }

  bool RebindDeadStorageSlot(
      uint64_t slot,
      const std::vector<spdk_env::SlotMemberReplace>& members) override {
    return distributed_env_client->RebindDeadStorageSlot(slot, members);
  }

  bool CallFileEnvAddReplica(
      uint64_t slot, const std::vector<spdk_env::SlotMemberReplace>& members,
      const std::atomic<bool>* abort_flag) override {
    return distributed_env_client->CallFileEnvAddReplica(slot, members,
                                                         abort_flag);
  }

  bool ResetSlotAllocatorServer(uint64_t slot) override {
    thread_safe_print::FaTs("reload_alloc_reset_enter", " slot=", slot);
    if (!distributed_env_client->ResetSlotAllocatorServer(slot)) {
      thread_safe_print::ThreadSafePrintLineToAllert(
          "add_replica reset block allocator failed slot=", slot);
      return false;
    }
    thread_safe_print::FaTs("reload_alloc_reset_done", " slot=", slot);
    return true;
  }

  bool ReloadSlotAllocator(uint64_t slot) override {
    thread_safe_print::FaTs("reload_alloc_enter", " slot=", slot);
    try {
      distributed_env_client->ReloadSlotAllocator(slot);
    } catch (const std::exception& error) {
      thread_safe_print::ThreadSafePrintLineToAllert(error.what());
      return false;
    }
    thread_safe_print::FaTs("reload_alloc_done", " slot=", slot);
    return true;
  }

  bool VerifySlotAllocatorContinuous(uint64_t slot,
                                     uint64_t* out_generation) override {
    return distributed_env_client->VerifySlotAllocatorContinuous(
        slot, out_generation);
  }

  Status ReportDataBlockUsed(const std::vector<uint64_t>& blocks) override {
    return distributed_env_client->ReportBlockUsedInCurrentCopy(blocks);
  }

  void WriteToDataBlockFromDmaBufferAsync(uint64_t which_block,
                                          const char* dma_buffer, uint64_t size,
                                          my_signal::MySignal* signal,
                                          int which_copy) override {
    assert(size <= spdk_env::kBytesPreDataBlock);
    distributed_env_client->WriteToCurrentCopyFromDmaBufferBlockAsync(
        which_block, size, dma_buffer, signal, which_copy);
  }

  void WriteToDataBlockFromDmaBufferAsync(
      const std::vector<uint64_t>& which_block_list, const char* dma_buffer,
      const std::vector<uint64_t>& size_list, my_signal::MySignal* signal,
      int which_copy) override {
    distributed_env_client->WriteToCurrentCopyFromDmaBufferBlockAsync(
        which_block_list, size_list, dma_buffer, signal, which_copy);
  }

  void GetBlockMetaInCopy(uint64_t block, std::string** storage_node,
                          uint64_t* lba, int slot) override {
    const uint64_t copy =
        slot >= 0 ? slot : distributed_env_client->GetWhichCopy();
    distributed_env_client->CheckBlockMeta(copy, block, *storage_node, *lba);
  }

  // #define ADB_TIME
  void AllocateDmaBufferAndReadFromDataBlockAsync(
      const std::vector<BlockHandle>& handle_list, char** dma_buffer,
      uint64_t* size, my_signal::MySignal* signal, int which_copy) override {
#ifdef ADB_TIME
    auto start_time = std::chrono::high_resolution_clock::now();
#endif

    uint64_t buffer_size = 0;
    for (const auto& h : handle_list) {
      buffer_size += h.size();
    }
    *size = buffer_size;
    if (buffer_size % spdk_env::kBytesPreLogicBlock != 0) {
      buffer_size = (buffer_size / spdk_env::kBytesPreLogicBlock) *
                    spdk_env::kBytesPreLogicBlock;
      buffer_size += spdk_env::kBytesPreLogicBlock;
    }

    *dma_buffer =
        spdk_env::DistributedEnvClient::AllocateDmaBuffer(buffer_size);

    {
#ifdef ADB_TIME
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          end_time - start_time);

      thread_safe_print::ThreadSafePrintLine("a_until_allocate_dma_buffer: ",
                                             duration.count());
#endif
    }

    assert(dma_buffer != nullptr);

    TEST_TD_RW_BK_W(auto start_time =
                        std::chrono::high_resolution_clock::now();)

    {
      std::vector<uint64_t> blocks_list;
      std::vector<uint64_t> size_list;
      blocks_list.reserve(handle_list.size());
      size_list.reserve(handle_list.size());
      for (const auto& h : handle_list) {
        blocks_list.push_back(h.offset());
        size_list.push_back(h.size());
      }
      const auto slot = which_copy < 0 ? distributed_env_client->GetWhichCopy()
                                       : static_cast<uint64_t>(which_copy);
      distributed_env_client->ReadFromBlockAsync(slot, blocks_list, size_list,
                                                 *dma_buffer, signal);
    }

    TEST_TD_RW_BK_W(
        auto end_time = std::chrono::high_resolution_clock::now();
        auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        auto c = (buffer_size + spdk_env::kBytesPreDataBlock - 1) /
                 spdk_env::kBytesPreDataBlock;
        thread_safe_print::ThreadSafePrintLine("XT2", duration.count(), c);

        signal->Wait(); end_time = std::chrono::high_resolution_clock::now();

        duration = std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_time);
        thread_safe_print::ThreadSafePrintLine("XT3", duration.count(), c);)

    {
#ifdef ADB_TIME
      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration = std::chrono::duration_cast<std::chrono::microseconds>(
          end_time - start_time);
      thread_safe_print::ThreadSafePrintLine(
          "a_until_send_read_from_block_request: ", duration.count());
#endif
    }
  }

  void AllocateButNotDoCopyBetweenDataBlock(
      uint64_t which_block, uint64_t from_copy, uint64_t to_copy,
      uint64_t* ret_block,
      std::vector<std::string*>& from_storage_node_name_list,
      std::vector<uint64_t>& from_lba_offset_list,
      std::vector<std::string*>& to_storage_node_name_list,
      std::vector<uint64_t>& to_lba_offset_list,
      uint64_t* generation) override {
    AllocateCopyDestination(distributed_env_client, which_block, from_copy,
                            to_copy, ret_block, from_storage_node_name_list,
                            from_lba_offset_list, to_storage_node_name_list,
                            to_lba_offset_list, generation);
  }

  void CopyDataBlocksAsync(uint64_t which_copy, uint32_t source_storage_node_id,
                           const std::string& destination_storage_node,
                           const std::vector<elsmtree_copy_range>& ranges,
                           my_signal::MySignal* signal) override {
    distributed_env_client->CopyDataBlocksAsync(
        which_copy, destination_storage_node, source_storage_node_id, ranges,
        signal);
  }

  char* AllocateDmaBuffer(uint64_t size) override {
    return spdk_env::DistributedEnvClient::AllocateDmaBuffer(size);
  }

  void FreeDmaBuffer(char*& dma_buffer) override {
    spdk_env::DistributedEnvClient::FreeDmaBuffer(dma_buffer);
  }

  spdk_env::DistributedEnvClient* distributed_env_client = nullptr;
};
}  // namespace env_main

namespace {
void AbortSlotBoundEnvChange(int fixed_slot, uint64_t requested_slot) {
  std::fprintf(stderr, "SlotBoundEnv is fixed to slot %d; refusing slot %llu\n",
               fixed_slot, static_cast<unsigned long long>(requested_slot));
  std::fflush(stderr);
  std::abort();
}

class SlotBoundFallbackEnv : public EnvWrapper {
 public:
  SlotBoundFallbackEnv(Env* base_env, int fixed_slot)
      : EnvWrapper(base_env), fixed_slot_(fixed_slot) {}

  void SetWhichCopy(uint64_t which_copy) override {
    if (which_copy != static_cast<uint64_t>(fixed_slot_)) {
      AbortSlotBoundEnvChange(fixed_slot_, which_copy);
    }
  }

  int GetWhichCopy() const override { return fixed_slot_; }

  uint64_t GetDataBlockCount(int = -1) const override {
    return target()->GetDataBlockCount(fixed_slot_);
  }

 private:
  int fixed_slot_;
};

class SlotBoundDistributedEnv : public EnvWrapper {
 public:
  SlotBoundDistributedEnv(Env* base_env,
                          env_main::DistributedEnvMain* distributed_env,
                          int fixed_slot)
      : EnvWrapper(base_env),
        distributed_env_(distributed_env),
        client_(distributed_env->distributed_env_client),
        fixed_slot_(fixed_slot) {}

  uint64_t GetAllocatorGeneration(uint64_t) override {
    return client_->GetAllocatorGeneration(fixed_slot_);
  }
  leveldb::Status IsolateDeadProcessGrants(
      uint64_t, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
      std::vector<uint64_t>* candidates) override {
    return client_->IsolateDeadProcessGrants(fixed_slot_, pool_incarnation,
                                             dead, candidates);
  }
  leveldb::Status ReclaimDeadProcessBlocks(
      uint64_t, uint64_t pool_incarnation, leveldb::ProcessIdentity dead,
      const std::vector<uint64_t>& unused) override {
    return client_->ReclaimDeadProcessBlocks(fixed_slot_, pool_incarnation,
                                             dead, unused);
  }
  uint64_t GetPoolIncarnation(int = -1) const override {
    return client_->GetPoolIncarnation(fixed_slot_);
  }
  Status ReleaseGcVersionBlocks(uint64_t slot, uint64_t pool_incarnation,
                                uint64_t vt_seq,
                                const std::vector<uint64_t>& blocks,
                                uint32_t batch_index,
                                bool is_final_batch) override {
    if (slot != static_cast<uint64_t>(fixed_slot_)) {
      return Status::InvalidArgument("GC pool does not match bound slot");
    }
    return client_->ReleaseGcVersionBlocks(slot, pool_incarnation, vt_seq,
                                           blocks, batch_index, is_final_batch);
  }
  spdk_env::ZookeeperClient* GetZookeeperClient() const override {
    return client_->GetZookeeperClient();
  }
  uint64_t GetDataBlockCount(int = -1) const override {
    return client_->GetDataBlockCount(fixed_slot_);
  }
  void RetireCommittedDataBlocks(std::vector<uint64_t>& blocks, int,
                                 uint64_t generation) override {
    client_->RetireCommittedBlocks(blocks, fixed_slot_, generation);
  }
  std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
      std::vector<uint64_t> blocks, int, uint64_t generation) override {
    return client_->GetBlockReturnExtents(std::move(blocks), fixed_slot_,
                                          generation);
  }
  void ReturnDataBlockExtents(std::vector<spdk_env::BlockReturnExtent> extents,
                              int) override {
    client_->ReturnBlockExtents(std::move(extents), fixed_slot_);
  }
  Status RemoveFile(const std::string& fname) override {
    return client_->DeleteFileInGivenCopySync(fname, fixed_slot_);
  }

  Status RemoveFiles(const std::vector<std::string>& fnames,
                     std::vector<Status>* statuses = nullptr) override {
    return client_->DeleteFilesInGivenCopySync(fnames, fixed_slot_, statuses);
  }

  Status RemoveFile(const std::string& fname, uint64_t) override {
    return RemoveFile(fname);
  }

  Status NewSequentialFile(const std::string& fname,
                           SequentialFile** result) override {
    return env_main::OpenReadableFile<env_main::SpdkSequentialFile>(
        client_, fixed_slot_, fname, result);
  }

  Status NewRandomAccessFile(const std::string& fname,
                             RandomAccessFile** result, int) override {
    return env_main::OpenReadableFile<env_main::SpdkRandomAccessFile>(
        client_, fixed_slot_, fname, result);
  }

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    const std::string name(spdk_env::CanonicalBlobfsBasename(fname));
    return env_main::OpenWritableFile(client_, fixed_slot_, name, 0, false,
                                      result);
  }

  Status NewWritableFileWithEasyFileName(
      const std::string& fname, WritableFile** result, uint64_t file_size_mb,
      bool create_new, const ProcessIdentity* writer) override {
    return env_main::OpenWritableFile(client_, fixed_slot_, fname, file_size_mb,
                                      create_new, result, writer);
  }

  Status NewWritableFile(spdk_env::BlobfsDistributedFileMeta* blob_meta,
                         WritableFile** result) override {
    if (blob_meta->GetWhichCopy() != fixed_slot_) {
      return Status::IOError(blob_meta->GetFileName(),
                             "blobfs meta belongs to a different slot");
    }
    return distributed_env_->NewWritableFile(blob_meta, result);
  }

  Status FileExists(const std::string& fname) override {
    spdk_env::BlobfsDistributedFileMeta meta;
    return client_->GetFileMetaSync(fixed_slot_, fname, meta);
  }

  Status GetChildren(const std::string&,
                     std::vector<std::string>* result) override {
    return client_->GetChildrenSync(fixed_slot_, *result);
  }

  Status GetFileSize(const std::string& fname, uint64_t* file_size) override {
    return env_main::LookupFileSize(client_, fixed_slot_, fname, file_size);
  }

  Status RenameFile(const std::string&, const std::string&) override {
    return Status::NotSupported("distributed RenameFile");
  }

  void AllocateDataBlock(uint64_t block_cnt, std::vector<uint64_t>& ret,
                         int) override {
    if (block_cnt == 0) {
      ret.clear();
      return;
    }
    ret = client_->AllocateBlocksInCurrentCopySync(block_cnt, fixed_slot_);
  }

  void SetWhichCopy(uint64_t which_copy) override {
    if (which_copy != static_cast<uint64_t>(fixed_slot_)) {
      AbortSlotBoundEnvChange(fixed_slot_, which_copy);
    }
  }

  int GetWhichCopy() const override { return fixed_slot_; }

  bool VerifySlotAllocatorContinuous(uint64_t slot,
                                     uint64_t* out_generation) override {
    return slot == static_cast<uint64_t>(fixed_slot_) &&
           client_->VerifySlotAllocatorContinuous(slot, out_generation);
  }

  Status ReportDataBlockUsed(const std::vector<uint64_t>& blocks) override {
    return client_->ReportBlockUsedInGivenCopy(blocks, fixed_slot_);
  }

  void WriteToDataBlockFromDmaBufferAsync(uint64_t block,
                                          const char* dma_buffer, uint64_t size,
                                          my_signal::MySignal* signal,
                                          int) override {
    client_->WriteToCurrentCopyFromDmaBufferBlockAsync(block, size, dma_buffer,
                                                       signal, fixed_slot_);
  }

  void WriteToDataBlockFromDmaBufferAsync(const std::vector<uint64_t>& blocks,
                                          const char* dma_buffer,
                                          const std::vector<uint64_t>& sizes,
                                          my_signal::MySignal* signal,
                                          int) override {
    client_->WriteToCurrentCopyFromDmaBufferBlockAsync(
        blocks, sizes, dma_buffer, signal, fixed_slot_);
  }

  void GetBlockMetaInCopy(uint64_t block, std::string** storage_node,
                          uint64_t* lba, int) override {
    client_->CheckBlockMeta(fixed_slot_, block, *storage_node, *lba);
  }

  void AllocateButNotDoCopyBetweenDataBlock(
      uint64_t which_block, uint64_t from_copy, uint64_t, uint64_t* ret_block,
      std::vector<std::string*>& from_storage_node_name_list,
      std::vector<uint64_t>& from_lba_offset_list,
      std::vector<std::string*>& to_storage_node_name_list,
      std::vector<uint64_t>& to_lba_offset_list,
      uint64_t* generation) override {
    env_main::AllocateCopyDestination(
        client_, which_block, from_copy, fixed_slot_, ret_block,
        from_storage_node_name_list, from_lba_offset_list,
        to_storage_node_name_list, to_lba_offset_list, generation);
  }

  void CopyDataBlocksAsync(uint64_t, uint32_t source_storage_node_id,
                           const std::string& destination_storage_node,
                           const std::vector<elsmtree_copy_range>& ranges,
                           my_signal::MySignal* signal) override {
    client_->CopyDataBlocksAsync(fixed_slot_, destination_storage_node,
                                 source_storage_node_id, ranges, signal);
  }

  void AllocateDmaBufferAndReadFromDataBlockAsync(
      const std::vector<BlockHandle>& handle_list, char** dma_buffer,
      uint64_t* size, my_signal::MySignal* signal, int) override {
    distributed_env_->AllocateDmaBufferAndReadFromDataBlockAsync(
        handle_list, dma_buffer, size, signal, fixed_slot_);
  }

  void FailSlotIoWithoutDetach(uint64_t, bool wait_nvme) override {
    client_->FailSlotIoWithoutDetach(fixed_slot_, wait_nvme);
  }

  void FailSlotIoOnFileEnv(uint64_t) override {
    client_->FailSlotIoOnFileEnv(fixed_slot_);
  }

  void AbortFileEnvRetries(bool abort) override {
    client_->AbortFileEnvRetries(abort);
  }

  void AbortIoToStorageIp(const std::string& old_ip) override {
    client_->AbortIoToStorageIp(old_ip);
  }

  void AbortCompactionXzdkIo() override { client_->AbortCompactionXzdkIo(); }

  bool RebindDeadStorageSlot(
      uint64_t,
      const std::vector<spdk_env::SlotMemberReplace>& members) override {
    return client_->RebindDeadStorageSlot(fixed_slot_, members);
  }

  bool CallFileEnvAddReplica(
      uint64_t, const std::vector<spdk_env::SlotMemberReplace>& members,
      const std::atomic<bool>* abort_flag) override {
    return client_->CallFileEnvAddReplica(fixed_slot_, members, abort_flag);
  }

  bool ResetSlotAllocatorServer(uint64_t) override {
    return distributed_env_->ResetSlotAllocatorServer(fixed_slot_);
  }

  bool ReloadSlotAllocator(uint64_t) override {
    return distributed_env_->ReloadSlotAllocator(fixed_slot_);
  }

  char* AllocateDmaBuffer(uint64_t size) override {
    return distributed_env_->AllocateDmaBuffer(size);
  }

  void FreeDmaBuffer(char*& dma_buffer) override {
    distributed_env_->FreeDmaBuffer(dma_buffer);
  }

 private:
  env_main::DistributedEnvMain* distributed_env_;
  spdk_env::DistributedEnvClient* client_;
  int fixed_slot_;
};
}  // namespace

Env* Env::NewSlotBoundEnv(Env* base_env, int fixed_slot) {
  if (base_env == nullptr || fixed_slot < 0) {
    std::fprintf(stderr,
                 "NewSlotBoundEnv requires a base Env and non-negative slot\n");
    std::fflush(stderr);
    std::abort();
  }
  auto* distributed_env = dynamic_cast<env_main::DistributedEnvMain*>(base_env);
  if (distributed_env != nullptr) {
    return new SlotBoundDistributedEnv(base_env, distributed_env, fixed_slot);
  }
  return new SlotBoundFallbackEnv(base_env, fixed_slot);
}

Env* Env::ForMainNode(spdk_env::DistributedEnvApp* app_manager,
                      int client_cnt) {
  std::stringstream ss1;
  for (const auto& s :
       my_config::g_xz_config.GetStorageNodeNamesForEachCopy()[0]) {
    ss1 << s << " ";
  }
  thread_safe_print::ThreadSafePrintLine("main node using storage node: ",
                                         ss1.str());
  ss1.str("");

  static spdk_env::DistributedEnvClient distributed_env_client{
      0, my_config::g_xz_config.GetStorageNodeNamesForEachCopy(), app_manager};
  static env_main::DistributedEnvMain env(&distributed_env_client);

  thread_safe_print::ThreadSafePrintLine("ForMainNode OK");

  static xz_wait_simple_rpc::Server main_node_first_run_others_wait(
      my_config::g_xz_config.GetMainNodeIp(),
      my_config::g_xz_config.GetWaitConnectPort());

  auto wait_cnt = client_cnt;
  for (int i = 0; i < wait_cnt; i++) {
    auto s = main_node_first_run_others_wait.WaitForMessage();
  }

  return &env;
}

Env* Env::ForClientNode(spdk_env::DistributedEnvApp* app_manager) {
  static xz_wait_simple_rpc::Client wait_main_node_to_init_first(
      my_config::g_xz_config.GetMainNodeIp(),
      my_config::g_xz_config.GetWaitConnectPort());

  wait_main_node_to_init_first.SendMessage("wating");

  static spdk_env::DistributedEnvClient distributed_env_client{
      0, my_config::g_xz_config.GetStorageNodeNamesForEachCopy(), app_manager};
  static env_main::DistributedEnvMain env(&distributed_env_client);

  return &env;
}

spdk_env::DistributedEnvApp* Env::SpdkApp(const std::string& json_path,
                                          int mem_size_mb) {
  char name[16] = {};
  pthread_getname_np(pthread_self(), name, sizeof(name));
  if (std::string_view(name) != "eLSM_daemon")
    pthread_setname_np(pthread_self(), "spdk_env");
  if (!my_config::IsUnsetFilePath(json_path)) {
    g_nvmf_config = json_path;
  }
  my_config::RequireReadableFilePathOrDie("kConfigJsonPath", g_nvmf_config);
  static spdk_env::DistributedEnvApp ret{
      my_config::g_xz_config.GetZookeeperServerHost(),
      g_zookeeper_receive_timeout,
      {static_cast<uint32_t>(spdk_env::GetWhoAmI() - 1), ProcessBootInc()}};
  static const bool started = [&] {
    thread_safe_print::FaTs("spdk_app_startnvmf_enter");
    ret.StartNvmf(g_nvmf_host_cpu_cores, g_nvmf_config, mem_size_mb);
    thread_safe_print::FaTs("spdk_app_startnvmf_done");
    return true;
  }();
  static_cast<void>(started);
  return &ret;
}

}  // namespace leveldb
