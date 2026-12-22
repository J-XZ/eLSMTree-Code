#ifndef STORAGE_LEVELDB_DB_FAULT_ENV_TEST_UTIL_H_
#define STORAGE_LEVELDB_DB_FAULT_ENV_TEST_UTIL_H_

#include <string>

#include "leveldb/env.h"

namespace leveldb::test {

class InjectedWritableFile : public WritableFile {
 public:
  InjectedWritableFile(WritableFile* inner, bool fail_sync, bool fail_close)
      : inner_(inner), fail_sync_(fail_sync), fail_close_(fail_close) {}
  ~InjectedWritableFile() override { delete inner_; }

  Status Append(const Slice& data) override { return inner_->Append(data); }
  Status Close() override {
    if (fail_close_) {
      return Status::IOError("injected close");
    }
    return inner_->Close();
  }
  Status Flush() override { return inner_->Flush(); }
  Status Sync() override {
    if (fail_sync_) {
      return Status::IOError("injected sync");
    }
    return inner_->Sync();
  }

 private:
  WritableFile* inner_;
  bool fail_sync_;
  bool fail_close_;
};

class FaultEnv : public EnvWrapper {
 public:
  explicit FaultEnv(Env* target) : EnvWrapper(target) {}

  bool fail_create = false;
  bool fail_sync = false;
  bool fail_close = false;

  Status NewWritableFile(const std::string& fname,
                         WritableFile** result) override {
    if (fail_create) {
      *result = nullptr;
      return Status::IOError(fname, "injected create");
    }
    WritableFile* inner = nullptr;
    Status s = target()->NewWritableFile(fname, &inner);
    if (!s.ok()) {
      return s;
    }
    *result = new InjectedWritableFile(inner, fail_sync, fail_close);
    return s;
  }

  Status NewWritableFileWithEasyFileName(
      const std::string& fname, WritableFile** result, uint64_t, bool = false,
      const ProcessIdentity* = nullptr) override {
    return NewWritableFile(fname, result);
  }
};

}  // namespace leveldb::test

#endif
