//
//  leveldb_db.h
//  YCSB-cpp
//
//  Copyright (c) 2020 Youngjae Lee <ls4154.lee@gmail.com>.
//

#ifndef YCSB_C_LEVELDB_DB_H_
#define YCSB_C_LEVELDB_DB_H_

#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "core/db.h"
#ifdef YCSB_KV_LOG
#include <atomic>
#include <cstdint>
#include "kvlog/kv_log.h"
#endif

namespace ycsbc {

class LeveldbDB : public DB {
 public:
  void Init() override;

  void Cleanup() override;

  leveldb::ElsMClient *GetElsMClient() override {
    const std::lock_guard<std::mutex> lock(mu_);
    return db_.get();
  }

  Status Read(
    const std::string &table, const std::string &key, const std::vector<std::string> *fields,
    std::vector<Field> &result
  ) override;
  Status Scan(
    const std::string &table, const std::string &key, int len,
    const std::vector<std::string> *fields, std::vector<std::vector<Field>> &result
  ) override;
  Status Update(
    const std::string &table, const std::string &key, std::vector<Field> &values
  ) override;
  Status Insert(
    const std::string &table, const std::string &key, std::vector<Field> &values
  ) override;
  Status Delete(const std::string &table, const std::string &key) override;

 private:
  void SerializeRow(const std::vector<Field> &values, std::string *data);
  void DeserializeRowFilter(
    std::vector<Field> *values, const std::string &data, const std::vector<std::string> &fields
  );
  void DeserializeRow(std::vector<Field> *values, const std::string &data);
  static std::unique_ptr<leveldb::ElsMClient> db_;
  static int ref_cnt_;
  static std::mutex mu_;
#ifdef YCSB_KV_LOG
  static std::unique_ptr<KvLogWriter> kv_log_;
  static KvMap scan_expected_;
  static std::unique_ptr<KvLogVerifier> scan_verifier_;
  static const leveldb::XzSnapshot *fixed_snapshot_;
  static std::string snapshot_ready_file_;
  static std::string crash_armed_file_;
  static std::atomic<uint64_t> scan_verified_ops_;
  static std::atomic<uint64_t> scan_mismatches_;
  static std::atomic<uint64_t> scan_pre_crash_errors_;
  static std::atomic<bool> scan_crash_interrupted_;
  template <typename Operation>
  Status LoggedWrite(const std::string &key, const std::string *data, Operation operation);
#endif
};

}  // namespace ycsbc

#endif  // YCSB_C_LEVELDB_DB_H_
