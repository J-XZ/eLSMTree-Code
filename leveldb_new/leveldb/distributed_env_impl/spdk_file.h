#pragma once

#include <algorithm>
#include <atomic>
#include <string>
#include <utility>

#include "distributed_env_util/blobfs_distributed_file.h"
#include "leveldb/env.h"
#include "my_signal.h"
#include "rte_memcpy.h"

namespace leveldb::env_main {

template <typename Client>
class SpdkSequentialFile : public leveldb::SequentialFile {
 public:
  SpdkSequentialFile(spdk_env::BlobfsDistributedFileMeta&& file_meta,
                     Client* client)
      : file_meta(std::move(file_meta)), client(client) {}

  Status Read(size_t n, Slice* result, char* scratch) override {
    result->clear();
    uint64_t not_read_size = file_meta.GetCurrentUsedSize() - current_read_size;
    n = std::min(n, not_read_size);

    if (n == 0) {
      return {};
    }

    char* dma_buffer = nullptr;
    char* ans_data = nullptr;
    uint64_t ans_size = 0;
    std::atomic<bool> read_failed{false};
    {
      my_signal::MySignalGuard sg;
      client->ReadFromFileAsync(file_meta, current_read_size, n, &dma_buffer,
                                &ans_data, &ans_size, sg.GetSignal(),
                                &read_failed);
    }
    if (read_failed.load(std::memory_order_relaxed)) {
      Client::FreeDmaBuffer(dma_buffer);
      return Status::IOError("SPDK file read failed");
    }
    rte_memcpy(scratch, ans_data, ans_size);
    *result = {scratch, ans_size};
    Client::FreeDmaBuffer(dma_buffer);
    current_read_size += n;
    return {};
  }

  Status Skip(uint64_t n) override {
    const auto remaining = file_meta.GetCurrentUsedSize() - current_read_size;
    current_read_size += std::min(n, remaining);
    return {};
  }

 private:
  uint64_t current_read_size = 0;
  spdk_env::BlobfsDistributedFileMeta file_meta;
  Client* client = nullptr;
};

template <typename Client>
class SpdkRandomAccessFile : public leveldb::RandomAccessFile {
 public:
  SpdkRandomAccessFile(spdk_env::BlobfsDistributedFileMeta&& file_meta,
                       Client* client)
      : file_meta(std::move(file_meta)), client(client) {}

  int64_t GetWhichClient() override { return file_meta.GetWhichClient(); }
  int GetWhichCopy() const override { return file_meta.GetWhichCopy(); }

  Status Read(uint64_t offset, size_t n, Slice* result,
              char* scratch) const override {
    result->clear();
    if (n == 0) return Status::OK();
    char* dma_buffer = nullptr;
    char* ans_data = nullptr;
    uint64_t ans_size = 0;
    std::atomic<bool> read_failed{false};
    {
      my_signal::MySignalGuard sg;
      client->ReadFromFileAsync(file_meta, offset, n, &dma_buffer, &ans_data,
                                &ans_size, sg.GetSignal(), &read_failed);
    }
    if (read_failed.load(std::memory_order_relaxed)) {
      Client::FreeDmaBuffer(dma_buffer);
      return Status::IOError("SPDK file read failed");
    }
    rte_memcpy(scratch, ans_data, ans_size);
    Client::FreeDmaBuffer(dma_buffer);
    *result = Slice{scratch, ans_size};
    return {};
  }

  Status ReadToRdmaBuffer(uint64_t offset, size_t n, Slice* result,
                          char** rdma_buffer) override {
    result->clear();
    *rdma_buffer = nullptr;
    if (n == 0) return Status::OK();
    char* ans_data = nullptr;
    uint64_t ans_size = 0;
    std::atomic<bool> read_failed{false};
    {
      my_signal::MySignalGuard sg;
      client->ReadFromFileAsync(file_meta, offset, n, rdma_buffer, &ans_data,
                                &ans_size, sg.GetSignal(), &read_failed);
    }
    if (read_failed.load(std::memory_order_relaxed)) {
      Client::FreeDmaBuffer(*rdma_buffer);
      return Status::IOError("SPDK file read failed");
    }

    *result = Slice{ans_data, ans_size};
    return {};
  }

  const spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() const override {
    return &file_meta;
  }
  uint64_t GetSize() override { return file_meta.GetCurrentUsedSize(); }

 private:
  spdk_env::BlobfsDistributedFileMeta file_meta;
  Client* client = nullptr;
};

template <typename Client>
class SpdkWritableFile : public WritableFile {
 public:
  SpdkWritableFile(spdk_env::BlobfsDistributedFileMeta&& file_meta,
                   Client* client)
      : file_meta_(std::move(file_meta)), client_(client) {
    async_append_signal_.Notify();
  }

  ~SpdkWritableFile() override {
    if (!closed_) (void)Close();
  }

  Status Append(const Slice& data) override {
    my_signal::MySignal signal;
    auto status = AppendAsync(data, &signal);
    signal.Wait();
    if (!status.ok()) return status;
    CheckAppend(signal);
    return sticky_error_;
  }

  Status AppendAsync(const Slice& data, my_signal::MySignal* signal) override {
    if (auto status = AppendStatus(); !status.ok()) {
      signal->Notify();
      return status;
    }
    return FinishAppend(client_->AppendToFileAsync(file_meta_, data.size(),
                                                   data.data(), signal),
                        signal);
  }

  Status AppendFromDmaBufferAsync(const Slice& data,
                                  my_signal::MySignal* signal) override {
    if (auto status = AppendStatus(); !status.ok()) {
      signal->Notify();
      return status;
    }
    return FinishAppend(client_->AppendFromDmaBufferToFileAsync(
                            file_meta_, data.size(), data.data(), signal),
                        signal);
  }

  spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() override {
    return &file_meta_;
  }

  uint64_t GetSize() override { return file_meta_.GetCurrentUsedSize(); }

  void SetDeferPublishToBatch(bool defer) override {
    batch_publish_mode_ = defer;
  }

  void Discard() override {
    closed_ = true;
    file_meta_.Clear();
  }

  Status Close() override {
    if (closed_) return sticky_error_;
    if (file_meta_.GetZkVersion() < 0) {
      DrainAppend();
    } else {
      Sync();
      file_meta_.Clear();
    }
    closed_ = true;
    return sticky_error_;
  }

  Status Flush() override { return {}; }

  Status Sync() override {
    if (closed_) return sticky_error_;
    auto status = DrainAppend();
    if (!status.ok()) return status;
    if (file_meta_.GetZkVersion() < 0 ? !batch_publish_mode_
                                      : file_meta_.IsDirty()) {
      status = client_->PutFileMeta(file_meta_);
    }
    if (!status.ok()) sticky_error_ = status;
    return status;
  }

  my_signal::MySignal* RegisterSubSignal() override {
    return async_append_signal_.RegisterSubSignal();
  }

  my_signal::MySignal* GetThisSignal() override {
    return &async_append_signal_;
  }

 private:
  void CheckAppend(my_signal::MySignal& signal) {
    if (sticky_error_.ok() && signal.Failed()) {
      sticky_error_ = Status::IOError("SPDK file append failed");
    }
    for (const auto& child : *signal.GetSubSignalList()) {
      if (!sticky_error_.ok()) break;
      CheckAppend(*child);
    }
  }

  Status DrainAppend() {
    async_append_signal_.Wait();
    CheckAppend(async_append_signal_);
    async_append_signal_.Notify();
    return sticky_error_;
  }

  Status AppendStatus() const {
    if (!sticky_error_.ok()) return sticky_error_;
    return closed_ ? Status::IOError("BlobFS file is closed") : Status::OK();
  }

  Status FinishAppend(Status status, my_signal::MySignal* signal) {
    if (!status.ok()) {
      sticky_error_ = status;
      signal->Notify();
    }
    return status;
  }

  my_signal::MySignal async_append_signal_;
  spdk_env::BlobfsDistributedFileMeta file_meta_;
  Client* client_;
  bool closed_ = false;
  bool batch_publish_mode_ = false;
  Status sticky_error_;
};

template <typename Client>
class BufferedSpdkManifestFile final : public WritableFile {
 public:
  BufferedSpdkManifestFile(spdk_env::BlobfsDistributedFileMeta&& file_meta,
                           Client* client)
      : inner_(std::move(file_meta), client) {}

  ~BufferedSpdkManifestFile() override { (void)Close(); }

  Status Append(const Slice& data) override {
    if (auto status = CheckOpen(); !status.ok()) return status;
    pending_buf_.append(data.data(), data.size());
    return Status::OK();
  }

  Status Flush() override { return CheckOpen(); }

  Status Sync() override {
    if (auto status = CheckOpen(); !status.ok()) return status;
    if (!pending_buf_.empty()) {
      sticky_error_ = inner_.Append(pending_buf_);
      pending_buf_.clear();
    }
    if (sticky_error_.ok()) sticky_error_ = inner_.Sync();
    if (!sticky_error_.ok()) inner_.Discard();
    return sticky_error_;
  }

  Status Close() override {
    if (closed_) return sticky_error_;
    closed_ = true;
    if (!pending_buf_.empty()) {
      pending_buf_.clear();
      inner_.Discard();
    } else if (sticky_error_.ok()) {
      sticky_error_ = inner_.Close();
    }
    return sticky_error_;
  }

  spdk_env::BlobfsDistributedFileMeta* GetBlobMeta() override {
    return inner_.GetBlobMeta();
  }

  uint64_t GetSize() override { return inner_.GetSize() + pending_buf_.size(); }

  void SetDeferPublishToBatch(bool defer) override {
    inner_.SetDeferPublishToBatch(defer);
  }

 private:
  Status CheckOpen() const {
    if (!sticky_error_.ok()) return sticky_error_;
    return closed_ ? Status::IOError("BlobFS file is closed") : Status::OK();
  }

  SpdkWritableFile<Client> inner_;
  std::string pending_buf_;
  bool closed_ = false;
  Status sticky_error_;
};

}  // namespace leveldb::env_main
