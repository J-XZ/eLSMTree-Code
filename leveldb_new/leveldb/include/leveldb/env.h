// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// An Env is an interface used by the leveldb implementation to access
// operating system functionality like the filesystem etc.  Callers
// may wish to provide a custom Env object when opening a database to
// get fine gain control; e.g., to rate limit file system operations.
//
// All Env implementations are safe for concurrent access from
// multiple threads without any external synchronization.

#ifndef STORAGE_LEVELDB_INCLUDE_ENV_H_
#define STORAGE_LEVELDB_INCLUDE_ENV_H_

#define HOW_TOO_SLOW 100

// [xzxz] GET_FLUSH_DATA_SIZE
// #define GET_FLUSH_DATA_SIZE

#include "distributed_env_util/blobfs_distributed_file.h"
#include "distributed_env_util/distributed_env_app.h"
#include "distributed_env_util/rpc_setup.h"
#include "leveldb/export.h"
#include "leveldb/status.h"
#include "my_signal.h"
#include "thread_safe_printx.h"
#include <atomic>
#include <atomic>
#include <atomic>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

struct elsmtree_copy_range;

namespace spdk_env {
struct SlotMemberReplace;
class ZookeeperClient;
}  // namespace spdk_env

namespace leveldb {

class BlockHandle;

extern int g_env_rpc_server_port;
extern std::string g_env_rpc_server_ip;
extern std::string g_zookeeper_server_host;
extern int g_zookeeper_receive_timeout;
extern std::string
    g_nvmf_config;  // JSON path; placeholder until -p kConfigJsonPath
extern std::vector<int> g_nvmf_host_cpu_cores;
extern std::vector<int> g_xzdk_reactor_cores;

// Flush BuildTable vs compaction/subcompaction NVMf core pick. Default is
// compaction. Job-level only (set around BuildTable).
inline thread_local bool tls_nvmf_flush_io = false;

class FlushNvmfIoGuard {
 public:
  FlushNvmfIoGuard() : prev_(tls_nvmf_flush_io) { tls_nvmf_flush_io = true; }
  ~FlushNvmfIoGuard() { tls_nvmf_flush_io = prev_; }
  FlushNvmfIoGuard(const FlushNvmfIoGuard&) = delete;
  FlushNvmfIoGuard& operator=(const FlushNvmfIoGuard&) = delete;

 private:
  bool prev_;
};

class FileLock;
class Logger;
class RandomAccessFile;
class SequentialFile;
class Slice;
class WritableFile;

class LEVELDB_EXPORT Env {
 public:
  Env();

  Env(const Env&) = delete;
  Env& operator=(const Env&) = delete;

  virtual ~Env();

  // Return a default environment suitable for the current operating
  // system.  Sophisticated users may wish to provide their own Env
  // implementation instead of relying on this default environment.
  //
  // The result of Default() belongs to leveldb and must never be deleted.

  static auto ForMainNode(spdk_env::DistributedEnvApp*, int client_cnt) -> Env*;
  static auto ForClientNode(spdk_env::DistributedEnvApp*) -> Env*;

  static auto Posix() -> Env*;

  static auto NewSlotBoundEnv(Env* base_env, int fixed_slot) -> Env*;

  static auto SpdkApp(const std::string& json_path, int mem_size_mb = -1)
      -> spdk_env::DistributedEnvApp*;

  // Create an object that sequentially reads the file with the specified name.
  // On success, stores a pointer to the new file in *result and returns OK.
  // On failure stores nullptr in *result and returns non-OK.  If the file does
  // not exist, returns a non-OK status.  Implementations should return a
  // NotFound status when the file does not exist.
  //
  // The returned file will only be accessed by one thread at a time.
  virtual Status NewSequentialFile(const std::string& fname,
                                   SequentialFile** result) = 0;

  // Create an object supporting random-access reads from the file with the
  // specified name.  On success, stores a pointer to the new file in
  // *result and returns OK.  On failure stores nullptr in *result and
  // returns non-OK.  If the file does not exist, returns a non-OK
  // status.  Implementations should return a NotFound status when the file does
  // not exist.
  //
  // The returned file may be concurrently accessed by multiple threads.
  virtual Status NewRandomAccessFile(const std::string& fname,
                                     RandomAccessFile** result,
                                     int which_copy) = 0;

  // Create an object that writes to a new file with the specified
  // name.  Deletes any existing file with the same name and creates a
  // new file.  On success, stores a pointer to the new file in
  // *result and returns OK.  On failure stores nullptr in *result and
  // returns non-OK.
  //
  // The returned file will only be accessed by one thread at a time.
  virtual Status NewWritableFile(const std::string& fname,
                                 WritableFile** result) = 0;

  virtual Status NewWritableFileWithEasyFileName(
      const std::string& /*fname*/, WritableFile** /*result*/,
      uint64_t /*file_size_mb*/, bool /*create_new*/ = false,
      const ProcessIdentity* = nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "NewWritableFileWithEasyFileName is not implemented");
    return {};
  }

  virtual Status NewWritableFile(
      spdk_env::BlobfsDistributedFileMeta* /*blob_meta*/,
      WritableFile** /*result*/) {
    return Status::NotSupported("");
  }

  // Create an object that either appends to an existing file, or
  // writes to a new file (if the file does not exist to begin with).
  // On success, stores a pointer to the new file in *result and
  // returns OK.  On failure stores nullptr in *result and returns
  // non-OK.
  //
  // The returned file will only be accessed by one thread at a time.
  //
  // May return an IsNotSupportedError error if this Env does
  // not allow appending to an existing file.  Users of Env (including
  // the leveldb implementation) must be prepared to deal with
  // an Env that does not support appending.
  virtual Status NewAppendableFile(const std::string& fname,
                                   WritableFile** result);

  virtual Status FileExists(const std::string& fname) = 0;

  // Store in *result the names of the children of the specified directory.
  // The names are relative to "dir".
  // Original contents of *results are dropped.
  virtual Status GetChildren(const std::string& dir,
                             std::vector<std::string>* result) = 0;

  // Delete the named file.
  virtual uint64_t GetStorageSlotGeneration(uint64_t) { return 0; }
  virtual uint64_t GetAllocatorGeneration(uint64_t /*slot*/) { return 1; }
  virtual void StopReturningBlocks() {}
  virtual uint64_t GetPoolIncarnation(int = -1) const { return 1; }
  virtual Status ReleaseGcVersionBlocks(uint64_t, uint64_t, uint64_t,
                                        const std::vector<uint64_t>&,
                                        uint32_t = 0, bool = true) {
    return Status::NotSupported("ReleaseGcVersionBlocks");
  }
  virtual Status IsolateDeadProcessGrants(uint64_t, uint64_t, ProcessIdentity,
                                          std::vector<uint64_t>*) {
    return Status::NotSupported("IsolateDeadProcessGrants");
  }
  virtual Status ReclaimDeadProcessBlocks(uint64_t, uint64_t, ProcessIdentity,
                                          const std::vector<uint64_t>&) {
    return Status::NotSupported("ReclaimDeadProcessBlocks");
  }

  virtual spdk_env::ZookeeperClient* GetZookeeperClient() const {
    return nullptr;
  }
  virtual uint64_t GetDataBlockCount(int = -1) const { return 0; }
  virtual void SetAllocatorIdentity(ProcessIdentity /*identity*/) {}
  virtual ProcessIdentity ComputeIdentity() const { return {}; }
  virtual std::string ComputeHostNqn() const { return {}; }
  virtual Status VerifyComputeBinding(uint32_t, uint64_t,
                                      const std::string&) const {
    return Status::NotSupported("VerifyComputeBinding");
  }
  virtual Status FenceComputeInstance(uint32_t, uint64_t) {
    return Status::NotSupported("FenceComputeInstance");
  }
  virtual Status DrainDeadComputeFromStorage(uint32_t, uint64_t,
                                             const std::string&,
                                             const std::string&) {
    return Status::NotSupported("DrainDeadComputeFromStorage");
  }
  virtual bool SupportsDeferredBlobPublish() const { return false; }
  virtual Status PublishFileMetasBatch(
      const std::vector<spdk_env::BlobfsDistributedFileMeta*>&) {
    return Status::NotSupported("PublishFileMetasBatch");
  }
  virtual Status RemoveDeferredBlob(
      const spdk_env::BlobfsDistributedFileMeta&) {
    return Status::NotSupported("RemoveDeferredBlob");
  }

  virtual Status RemoveFile(const std::string& fname) = 0;
  virtual Status RemoveFiles(const std::vector<std::string>& fnames,
                             std::vector<Status>* statuses = nullptr);
  virtual Status RemoveFile(const std::string&, uint64_t) {
    return Status::NotSupported("RemoveFile");
  }

  // Create the specified directory.
  virtual Status CreateDir(const std::string& dirname) = 0;

  // Delete the specified directory.
  virtual Status RemoveDir(const std::string& dirname) = 0;

  // Store the size of fname in *file_size.
  virtual Status GetFileSize(const std::string& fname, uint64_t* file_size) = 0;

  // Rename file src to target.
  virtual Status RenameFile(const std::string& src,
                            const std::string& target) = 0;

  // Lock the specified file.  Used to prevent concurrent access to
  // the same db by multiple processes.  On failure, stores nullptr in
  // *lock and returns non-OK.
  //
  // On success, stores a pointer to the object that represents the
  // acquired lock in *lock and returns OK.  The caller should call
  // UnlockFile(*lock) to release the lock.  If the process exits,
  // the lock will be automatically released.
  //
  // If somebody else already holds the lock, finishes immediately
  // with a failure.  I.e., this call does not wait for existing locks
  // to go away.
  //
  // May create the named file if it does not already exist.
  virtual Status LockFile(const std::string& fname, FileLock** lock) = 0;

  // Release the lock acquired by a previous successful call to LockFile.
  // REQUIRES: lock was returned by a successful LockFile() call
  // REQUIRES: lock has not already been unlocked.
  virtual Status UnlockFile(FileLock* lock) = 0;

  // Arrange to run "(*function)(arg)" once in a background thread.
  //
  // "function" may run in an unspecified thread.  Multiple functions
  // added to the same Env may run concurrently in different threads.
  // I.e., the caller may not assume that background work items are
  // serialized.
  virtual void Schedule(void (*function)(void* arg), void* arg) = 0;

  // Start a new thread, invoking "function(arg)" within the new thread.
  // When "function(arg)" returns, the thread will be destroyed.
  virtual void StartThread(void (*function)(void* arg), void* arg) = 0;

  // *path is set to a temporary directory that can be used for testing. It may
  // or may not have just been created. The directory may or may not differ
  // between runs of the same process, but subsequent calls will return the
  // same directory.
  virtual Status GetTestDirectory(std::string* path) = 0;

  // Create and return a log file for storing informational messages.
  virtual Status NewLogger(const std::string& fname, Logger** result) = 0;

  // Returns the number of micro-seconds since some fixed point in time. Only
  // useful for computing deltas of time.
  virtual uint64_t NowMicros() = 0;

  // Sleep/delay the thread for the prescribed number of micro-seconds.
  virtual void SleepForMicroseconds(int micros) = 0;

  virtual void AllocateDataBlock(uint64_t /*block_cnt*/,
                                 std::vector<uint64_t>& /*ret*/,
                                 int /*which_copy*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "Allocate4KBlock is not implemented");
  }

  virtual void RetireCommittedDataBlocks(std::vector<uint64_t>& /*blocks*/,
                                         int /*slot*/,
                                         uint64_t /*generation*/) {}
  virtual void AuthorizeCommittedRetirement(uint64_t /*slot*/,
                                            uint32_t /*node*/) {}

  virtual std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
      std::vector<uint64_t> /*blocks*/, int /*slot*/, uint64_t /*generation*/) {
    return {};
  }

  virtual void ReturnDataBlockExtents(
      std::vector<spdk_env::BlockReturnExtent> /*extents*/, int /*slot*/) {}

  virtual void SetWhichCopy(uint64_t /*which_copy*/) {}
  virtual int GetWhichCopy() const { return -1; }

  // Fail in-flight I/O on this storage slot and stop reconnect. Does not
  // detach the NVMe controller. No-op on Env implementations without NVMe.
  // wait_nvme=false posts NVMe disable without joining it (freeze RPC);
  // apply / AddReplica rebind pass true and join any in-flight disable.
  virtual void FailSlotIoWithoutDetach(uint64_t /*slot*/,
                                       bool /*wait_nvme*/ = true) {}
  virtual void FailSlotIoOnFileEnv(uint64_t /*slot*/) {}
  // Create/Delete file-env RPC retries for up to 300s. Freeze must abort
  // them immediately so SetStorageFrozen can take mutex_. Apply clears this
  // before LogAndApply so MANIFEST can use the new primary.
  virtual void AbortFileEnvRetries(bool /*abort*/) {}
  virtual void AbortIoToStorageIp(const std::string& /*old_ip*/) {}
  virtual void AbortCompactionXzdkIo() {}
  virtual bool RebindDeadStorageSlot(
      uint64_t /*slot*/,
      const std::vector<spdk_env::SlotMemberReplace>& /*members*/) {
    return true;
  }
  virtual bool CallFileEnvAddReplica(
      uint64_t /*slot*/,
      const std::vector<spdk_env::SlotMemberReplace>& /*members*/,
      const std::atomic<bool>* abort_flag = nullptr) {
    return abort_flag == nullptr ||
           !abort_flag->load(std::memory_order_acquire);
  }
  virtual bool ResetSlotAllocatorServer(uint64_t /*slot*/) { return true; }
  virtual bool ReloadSlotAllocator(uint64_t /*slot*/) { return true; }

  virtual bool VerifySlotAllocatorContinuous(
      uint64_t /*slot*/, uint64_t* /*out_generation*/ = nullptr) {
    return false;
  }

  virtual Status ReportDataBlockUsed(const std::vector<uint64_t>& /*blocks*/) {
    return Status::OK();
  }

  virtual void WriteToDataBlockFromDmaBufferAsync(
      uint64_t /*which_block*/, const char* /*dma_buffer*/, uint64_t /*size*/,
      my_signal::MySignal* /*signal*/, int /*which_copy*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "WriteTo4KBlockFromDmaBufferAsync is not implemented");
  }

  virtual void WriteToDataBlockFromDmaBufferAsync(
      const std::vector<uint64_t>& /*which_block_list*/,
      const char* /*dma_buffer*/, const std::vector<uint64_t>& /*size_list*/,
      my_signal::MySignal* /*signal*/, int /*which_copy*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "WriteTo4KBlockFromDmaBufferAsync is not implemented");
  }

  virtual void GetBlockMetaInCopy(uint64_t /*block*/,
                                  std::string** /*storage_node*/,
                                  uint64_t* /*lba*/, int /*slot*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "GetBlockMetaInCopy is not implemented");
  }

  virtual char* AllocateDmaBuffer(uint64_t /*size*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "AllocateDmaBuffer is not implemented");
    return nullptr;
  }

  virtual void FreeDmaBuffer(char*& /*dma_buffer*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "FreeDmaBuffer is not implemented");
  }

  virtual void AllocateButNotDoCopyBetweenDataBlock(
      uint64_t which_block, uint64_t from_copy, uint64_t to_copy,
      uint64_t* ret_block,
      std::vector<std::string*>& from_storage_node_name_list,
      std::vector<uint64_t>& from_lba_offset_list,
      std::vector<std::string*>& to_storage_node_name_list,
      std::vector<uint64_t>& to_lba_offset_list,
      uint64_t* generation = nullptr) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "AllocateButNotDoCopyBetweenDataBlock is not implemented");
  }

  virtual void CopyDataBlocksAsync(uint64_t, uint32_t, const std::string&,
                                   const std::vector<elsmtree_copy_range>&,
                                   my_signal::MySignal* signal) {
    signal->FailNotify();
  }

  virtual void AllocateDmaBufferAndReadFromDataBlockAsync(
      const std::vector<BlockHandle>& /*handle_list*/, char** /*dma_buffer*/,
      uint64_t* /*size*/, my_signal::MySignal* /*signal*/,
      int which_copy = -1) {
    std::fprintf(stderr,
                 "AllocateDmaBufferAndReadFromDataBlockAsync is not "
                 "implemented\n");
    std::abort();
  }
};

// A file abstraction for reading sequentially through a file
class LEVELDB_EXPORT SequentialFile {
 public:
  SequentialFile() = default;

  SequentialFile(const SequentialFile&) = delete;
  SequentialFile& operator=(const SequentialFile&) = delete;

  virtual ~SequentialFile();

  // Read up to "n" bytes from the file.  "scratch[0..n-1]" may be
  // written by this routine.  Sets "*result" to the data that was
  // read (including if fewer than "n" bytes were successfully read).
  // May set "*result" to point at data in "scratch[0..n-1]", so
  // "scratch[0..n-1]" must be live when "*result" is used.
  // If an error was encountered, returns a non-OK status.
  //
  // REQUIRES: External synchronization
  virtual Status Read(size_t n, Slice* result, char* scratch) = 0;

  // Skip "n" bytes from the file. This is guaranteed to be no
  // slower that reading the same data, but may be faster.
  //
  // If end of file is reached, skipping will stop at the end of the
  // file, and Skip will return OK.
  //
  // REQUIRES: External synchronization
  virtual Status Skip(uint64_t n) = 0;
};

// A file abstraction for randomly reading the contents of a file.
class LEVELDB_EXPORT RandomAccessFile {
 public:
  RandomAccessFile() = default;

  RandomAccessFile(const RandomAccessFile&) = delete;
  RandomAccessFile& operator=(const RandomAccessFile&) = delete;
  virtual int64_t GetWhichClient() { return UNKNOWN_WHICH_CLIENT; }
  virtual int GetWhichCopy() const { return -1; }
  virtual ~RandomAccessFile();

  // Read up to "n" bytes from the file starting at "offset".
  // "scratch[0..n-1]" may be written by this routine.  Sets "*result"
  // to the data that was read (including if fewer than "n" bytes were
  // successfully read).  May set "*result" to point at data in
  // "scratch[0..n-1]", so "scratch[0..n-1]" must be live when
  // "*result" is used.  If an error was encountered, returns a non-OK
  // status.
  //
  // Safe for concurrent use by multiple threads.
  virtual Status Read(uint64_t offset, size_t n, Slice* result,
                      char* scratch) const = 0;

  virtual Status ReadToRdmaBuffer(uint64_t /*offset*/, size_t /*n*/,
                                  Slice* /*result*/, char** /*rdma_buffer*/) {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "ReadToRdmaBuffer is not implemented");
    return {};
  }

  virtual const spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() const {
    return nullptr;
  }
  virtual uint64_t GetSize() { return 0; }
};

// A file abstraction for sequential writing.  The implementation
// must provide buffering since callers may append small fragments
// at a time to the file.
class LEVELDB_EXPORT WritableFile {
 public:
  WritableFile() = default;

  WritableFile(const WritableFile&) = delete;
  WritableFile& operator=(const WritableFile&) = delete;

  virtual ~WritableFile();

  virtual Status Append(const Slice& data) = 0;

  virtual Status AppendAsync(const Slice& /*data*/,
                             my_signal::MySignal* signal) {
    signal->Notify();
    return Status::NotSupported("AppendAsync is not implemented");
  }

  virtual Status AppendFromDmaBufferAsync(const Slice& /*data*/,
                                          my_signal::MySignal* signal) {
    signal->Notify();
    return Status::NotSupported("AppendFromDmaBufferAsync is not implemented");
  }

  virtual Status Close() = 0;
  virtual Status Flush() = 0;
  virtual Status Sync() = 0;
  virtual my_signal::MySignal* RegisterSubSignal() {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "RegisterSubSignal is not implemented");
    return nullptr;
  }
  virtual my_signal::MySignal* GetThisSignal() {
    thread_safe_print::ThreadSafePrintLineToStdErr(
        "GetThisSignal is not implemented");
    return nullptr;
  }
  virtual void SetDeferPublishToBatch(bool) {}
  virtual void Discard() {}
  virtual spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() { return nullptr; }
  virtual uint64_t GetSize() { return 0; }
};

// An interface for writing log messages.
class LEVELDB_EXPORT Logger {
 public:
  Logger() = default;

  Logger(const Logger&) = delete;
  Logger& operator=(const Logger&) = delete;

  virtual ~Logger();

  // Write an entry to the log file with the specified format.
  virtual void Logv(const char* format, std::va_list ap) = 0;
};

// Identifies a locked file.
class LEVELDB_EXPORT FileLock {
 public:
  FileLock() = default;

  FileLock(const FileLock&) = delete;
  FileLock& operator=(const FileLock&) = delete;

  virtual ~FileLock();
};

// Log the specified data to *info_log if info_log is non-null.
void Log(Logger* info_log, const char* format, ...)
#if defined(__GNUC__) || defined(__clang__)
    __attribute__((__format__(__printf__, 2, 3)))
#endif
    ;

// A utility routine: write "data" to the named file.
LEVELDB_EXPORT Status WriteStringToFile(Env* env, const Slice& data,
                                        const std::string& fname);

// A utility routine: read contents of named file into *data
LEVELDB_EXPORT Status ReadFileToString(Env* env, const std::string& fname,
                                       std::string* data);

// An implementation of Env that forwards all calls to another Env.
// May be useful to clients who wish to override just part of the
// functionality of another Env.
class LEVELDB_EXPORT EnvWrapper : public Env {
 public:
  // Initialize an EnvWrapper that delegates all calls to *t.
  explicit EnvWrapper(Env* t) : target_(t) {}

  // Return the target to which this Env forwards all calls.
  [[nodiscard]] Env* target() const { return target_; }  // NOLINT

  // The following text is boilerplate that forwards all methods to target().
  Status NewSequentialFile(const std::string& f, SequentialFile** r) override {
    return target_->NewSequentialFile(f, r);
  }
  Status NewRandomAccessFile(const std::string& f, RandomAccessFile** r,
                             int which_version) override {
    return target_->NewRandomAccessFile(f, r, which_version);
  }
  Status NewWritableFile(const std::string& f, WritableFile** r) override {
    return target_->NewWritableFile(f, r);
  }
  Status NewAppendableFile(const std::string& f, WritableFile** r) override {
    return target_->NewAppendableFile(f, r);
  }
  Status FileExists(const std::string& f) override {
    return target_->FileExists(f);
  }
  Status GetChildren(const std::string& dir,
                     std::vector<std::string>* r) override {
    return target_->GetChildren(dir, r);
  }
  uint64_t GetStorageSlotGeneration(uint64_t slot) override {
    return target_->GetStorageSlotGeneration(slot);
  }
  uint64_t GetAllocatorGeneration(uint64_t slot) override {
    return target_->GetAllocatorGeneration(slot);
  }
  uint64_t GetPoolIncarnation(int which_copy = -1) const override {
    return target_->GetPoolIncarnation(which_copy);
  }
  Status ReleaseGcVersionBlocks(uint64_t slot, uint64_t pool_incarnation,
                                uint64_t vt_seq,
                                const std::vector<uint64_t>& blocks,
                                uint32_t batch_index = 0,
                                bool is_final_batch = true) override {
    return target_->ReleaseGcVersionBlocks(slot, pool_incarnation, vt_seq,
                                           blocks, batch_index, is_final_batch);
  }
  spdk_env::ZookeeperClient* GetZookeeperClient() const override {
    return target_->GetZookeeperClient();
  }
  Status IsolateDeadProcessGrants(uint64_t slot, uint64_t pool_incarnation,
                                  ProcessIdentity dead,
                                  std::vector<uint64_t>* candidates) override {
    return target_->IsolateDeadProcessGrants(slot, pool_incarnation, dead,
                                             candidates);
  }
  Status ReclaimDeadProcessBlocks(
      uint64_t slot, uint64_t pool_incarnation, ProcessIdentity dead,
      const std::vector<uint64_t>& unused) override {
    return target_->ReclaimDeadProcessBlocks(slot, pool_incarnation, dead,
                                             unused);
  }
  uint64_t GetDataBlockCount(int which_copy = -1) const override {
    return target_->GetDataBlockCount(which_copy);
  }
  bool ResetSlotAllocatorServer(uint64_t slot) override {
    return target_->ResetSlotAllocatorServer(slot);
  }
  bool ReloadSlotAllocator(uint64_t slot) override {
    return target_->ReloadSlotAllocator(slot);
  }
  bool VerifySlotAllocatorContinuous(
      uint64_t slot, uint64_t* out_generation = nullptr) override {
    return target_->VerifySlotAllocatorContinuous(slot, out_generation);
  }
  Status ReportDataBlockUsed(const std::vector<uint64_t>& blocks) override {
    return target_->ReportDataBlockUsed(blocks);
  }
  ProcessIdentity ComputeIdentity() const override {
    return target_->ComputeIdentity();
  }
  std::string ComputeHostNqn() const override {
    return target_->ComputeHostNqn();
  }
  Status VerifyComputeBinding(uint32_t node, uint64_t boot,
                              const std::string& ip) const override {
    return target_->VerifyComputeBinding(node, boot, ip);
  }
  Status FenceComputeInstance(uint32_t node, uint64_t boot) override {
    return target_->FenceComputeInstance(node, boot);
  }
  Status DrainDeadComputeFromStorage(uint32_t node, uint64_t boot,
                                     const std::string& ip,
                                     const std::string& hostnqn) override {
    return target_->DrainDeadComputeFromStorage(node, boot, ip, hostnqn);
  }
  bool SupportsDeferredBlobPublish() const override {
    return target_->SupportsDeferredBlobPublish();
  }
  Status PublishFileMetasBatch(
      const std::vector<spdk_env::BlobfsDistributedFileMeta*>& files) override {
    return target_->PublishFileMetasBatch(files);
  }
  Status RemoveDeferredBlob(
      const spdk_env::BlobfsDistributedFileMeta& meta) override {
    return target_->RemoveDeferredBlob(meta);
  }
  void RetireCommittedDataBlocks(std::vector<uint64_t>& blocks, int slot,
                                 uint64_t generation) override {
    target_->RetireCommittedDataBlocks(blocks, slot, generation);
  }
  std::vector<spdk_env::BlockReturnExtent> GetBlockReturnExtents(
      std::vector<uint64_t> blocks, int slot, uint64_t generation) override {
    return target_->GetBlockReturnExtents(std::move(blocks), slot, generation);
  }
  void ReturnDataBlockExtents(std::vector<spdk_env::BlockReturnExtent> extents,
                              int slot) override {
    target_->ReturnDataBlockExtents(std::move(extents), slot);
  }
  Status RemoveFile(const std::string& f) override {
    return target_->RemoveFile(f);
  }
  Status RemoveFiles(const std::vector<std::string>& fnames,
                     std::vector<Status>* statuses = nullptr) override {
    return target_->RemoveFiles(fnames, statuses);
  }
  Status CreateDir(const std::string& d) override {
    return target_->CreateDir(d);
  }
  Status RemoveDir(const std::string& d) override {
    return target_->RemoveDir(d);
  }
  Status GetFileSize(const std::string& f, uint64_t* s) override {
    return target_->GetFileSize(f, s);
  }
  Status RenameFile(const std::string& s, const std::string& t) override {
    return target_->RenameFile(s, t);
  }
  Status LockFile(const std::string& f, FileLock** l) override {
    return target_->LockFile(f, l);
  }
  Status UnlockFile(FileLock* l) override { return target_->UnlockFile(l); }
  void Schedule(void (*f)(void*), void* a) override {
    return target_->Schedule(f, a);
  }
  void StartThread(void (*f)(void*), void* a) override {
    return target_->StartThread(f, a);
  }
  Status GetTestDirectory(std::string* path) override {
    return target_->GetTestDirectory(path);
  }
  Status NewLogger(const std::string& fname, Logger** result) override {
    return target_->NewLogger(fname, result);
  }
  uint64_t NowMicros() override { return target_->NowMicros(); }
  void SleepForMicroseconds(int micros) override {
    target_->SleepForMicroseconds(micros);
  }

 private:
  Env* target_;
};

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_ENV_H_
