//
//  leveldb_db.cc
//  YCSB-cpp
//
//  Copyright (c) 2020 Youngjae Lee <ls4154.lee@gmail.com>.
//  Modifications Copyright 2023 Chengye YU <yuchengye2013 AT outlook.com>.
//

#include "leveldb_db.h"
#include "core/db_factory.h"
#include "utils/utils.h"
#include <cassert>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <cstring>
#include <vector>
#ifdef YCSB_KV_LOG
#include "core/client.h"
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <unistd.h>
#endif

namespace ycsbc {

static DB::Status ClientStatus(const leveldb::Status &s) {
  if (s.ok()) {
    return DB::kOK;
  }
  if (s.IsNotFound()) {
    return DB::kNotFound;
  }
  if (s.IsOutcomeUnknown()) {
    return DB::kOutcomeUnknown;
  }
  return DB::kError;
}

std::unique_ptr<leveldb::ElsMClient> LeveldbDB::db_;
int LeveldbDB::ref_cnt_ = 0;
std::mutex LeveldbDB::mu_;

#ifdef YCSB_KV_LOG
std::unique_ptr<KvLogWriter> LeveldbDB::kv_log_;

KvMap LeveldbDB::scan_expected_;
std::unique_ptr<KvLogVerifier> LeveldbDB::scan_verifier_;
const leveldb::XzSnapshot *LeveldbDB::fixed_snapshot_ = nullptr;
std::string LeveldbDB::snapshot_ready_file_;
std::string LeveldbDB::crash_armed_file_;
std::atomic<uint64_t> LeveldbDB::scan_verified_ops_{};
std::atomic<uint64_t> LeveldbDB::scan_mismatches_{};
std::atomic<uint64_t> LeveldbDB::scan_pre_crash_errors_{};
std::atomic<bool> LeveldbDB::scan_crash_interrupted_{};

static void PublishScanCount(const std::string &path, uint64_t count) {
  if (path.empty()) {
    return;
  }
  std::string tmp = path + ".tmp.XXXXXX";
  const auto data = std::to_string(count) + "\n";
  const int fd    = mkstemp(tmp.data());
  if (fd < 0) {
    throw std::runtime_error("cannot create scan count file for " + path);
  }
  const auto written = write(fd, data.data(), data.size());
  if (
    close(fd) != 0 || written != static_cast<ssize_t>(data.size()) ||
    std::rename(tmp.c_str(), path.c_str()) != 0
  ) {
    unlink(tmp.c_str());
    throw std::runtime_error("cannot publish scan count to " + path);
  }
}

template <typename Operation>
DB::Status LeveldbDB::LoggedWrite(
  const std::string &key, const std::string *data, Operation operation
) {
  if (!kv_log_) {
    return operation();
  }
  auto lock         = kv_log_->LockKey(key);
  const auto status = operation();
  if (status == kOK) {
    if (data) {
      kv_log_->Put(key, *data);
    } else {
      kv_log_->Delete(key);
    }
  }
  return status;
}
#endif

void LeveldbDB::Init() {
  const std::lock_guard<std::mutex> lock(mu_);
  const auto &props = *props_;
  if (
    props.GetProperty("leveldb.format", "single") != "single" ||
    props.GetProperty("leveldb.destroy", "false") == "true" ||
    std::stoi(props.GetProperty("leveldb.filter_bits", "0")) > 0
  ) {
    throw utils::Exception("Unsupported distributed LevelDB options");
  }
  if (!db_) {
#ifdef YCSB_KV_LOG
    const auto path = props.GetProperty("kv_log_path");
    if (!path.empty()) {
      kv_log_ = std::make_unique<KvLogWriter>(path);
    }
#endif
    leveldb::ElsMClient::Config config;
    std::istringstream seeds(props.GetProperty("elsm.main_addr", ""));
    std::string addr;
    while (std::getline(seeds, addr, ',')) {
      addr = utils::Trim(addr);
      if (!addr.empty()) {
        config.main_addrs.push_back(addr);
      }
    }
    if (config.main_addrs.empty()) {
      throw utils::Exception("Missing elsm.main_addr");
    }
    const auto max_writes_prop =
      utils::Trim(props.GetProperty("elsm.max_inflight_writes_per_node", ""));
    if (!max_writes_prop.empty()) {
      const int v = std::stoi(max_writes_prop);
      if (v < 1 || v > 255) {
        throw utils::Exception("elsm.max_inflight_writes_per_node must be in [1, 255]");
      }
      config.max_inflight_writes_per_node = static_cast<uint32_t>(v);
    }
    auto client = std::make_unique<leveldb::ElsMClient>(std::move(config));
    auto status = client->Connect();
    if (!status.ok()) {
      throw utils::Exception(status.ToString());
    }
    std::string digest;
    status = client->GetDbProperty("leveldb.options-digest", &digest);
    if (!status.ok()) {
      throw utils::Exception(status.ToString());
    }
    std::cout << digest << std::endl;
    db_ = std::move(client);
#ifdef YCSB_KV_LOG
    const auto scan_expect_path = props.GetProperty("kv_log_scan_expect_path");
    if (!scan_expect_path.empty()) {
      scan_verified_ops_      = 0;
      scan_mismatches_        = 0;
      scan_pre_crash_errors_  = 0;
      scan_crash_interrupted_ = false;
      snapshot_ready_file_    = props.GetProperty("kv_log_snapshot_ready_file");
      crash_armed_file_       = props.GetProperty("kv_log_crash_armed_file");
      try {
        uint64_t entries = 0;
        KvLogReplay(scan_expect_path, &scan_expected_, &entries);
        if (scan_expected_.empty()) {
          throw utils::Exception("empty scan expectation");
        }
        scan_verifier_  = std::make_unique<KvLogVerifier>(scan_expected_);
        fixed_snapshot_ = db_->GetSnapshot();
        if (!fixed_snapshot_) {
          throw utils::Exception("fixed snapshot acquisition failed");
        }
      } catch (...) {
        scan_verifier_.reset();
        scan_expected_.clear();
        db_.reset();
        throw;
      }
    }
#endif
  }
  ++ref_cnt_;
}

void LeveldbDB::Cleanup() {
  const std::lock_guard<std::mutex> lock(mu_);
#ifdef YCSB_KV_LOG
  if (--ref_cnt_ == 0) {
    const bool had_scan_mode = (scan_verifier_ != nullptr || fixed_snapshot_ != nullptr);
    if (fixed_snapshot_ && db_) {
      db_->ReleaseSnapshot(fixed_snapshot_);
      fixed_snapshot_ = nullptr;
    }
    db_.reset();
    scan_verifier_.reset();
    scan_expected_.clear();
    if (kv_log_) {
      kv_log_->Close();
      kv_log_.reset();
    }
    if (had_scan_mode) {
      const auto mismatches = scan_mismatches_.load();
      const auto errors     = scan_pre_crash_errors_.load();
      std::cout << "KV_LOG_SNAPSHOT_SCAN_SUMMARY verified_ops=" << scan_verified_ops_.load()
                << " mismatches=" << mismatches << " pre_crash_errors=" << errors
                << " crash_interrupted=" << static_cast<int>(scan_crash_interrupted_.load())
                << std::endl;
      if (mismatches || errors) {
        throw std::runtime_error("fixed snapshot scan failed");
      }
    }
  }
#else
  if (--ref_cnt_ == 0) {
    db_.reset();
  }
#endif
}

void LeveldbDB::SerializeRow(const std::vector<Field> &values, std::string *data) {
  for (const Field &field : values) {
    uint32_t len = field.name.size();
    data->append(reinterpret_cast<char *>(&len), sizeof(uint32_t));
    data->append(field.name.data(), field.name.size());
    len = field.value.size();
    data->append(reinterpret_cast<char *>(&len), sizeof(uint32_t));
    data->append(field.value.data(), field.value.size());
  }
}

void LeveldbDB::DeserializeRowFilter(
  std::vector<Field> *values, const std::string &data, const std::vector<std::string> &fields
) {
  const char *p                                        = data.data();
  const char *lim                                      = p + data.size();

  std::vector<std::string>::const_iterator filter_iter = fields.begin();
  while (p != lim && filter_iter != fields.end()) {
    assert(p < lim);
    uint32_t len;
    std::memcpy(&len, p, sizeof(len));
    p += sizeof(len);
    std::string field(p, static_cast<const size_t>(len));
    p += len;
    std::memcpy(&len, p, sizeof(len));
    p += sizeof(uint32_t);
    std::string value(p, static_cast<const size_t>(len));
    p += len;
    if (*filter_iter == field) {
      values->push_back({field, value});
      filter_iter++;
    }
  }
  assert(values->size() == fields.size());
}

void LeveldbDB::DeserializeRow(std::vector<Field> *values, const std::string &data) {
  const char *p   = data.data();
  const char *lim = p + data.size();
  while (p != lim) {
    assert(p < lim);
    uint32_t len;
    std::memcpy(&len, p, sizeof(len));
    p += sizeof(len);
    std::string field(p, static_cast<const size_t>(len));
    p += len;
    std::memcpy(&len, p, sizeof(len));
    p += sizeof(uint32_t);
    std::string value(p, static_cast<const size_t>(len));
    p += len;
    values->push_back({field, value});
  }
}

DB::Status LeveldbDB::Read(
  const std::string &table, const std::string &key, const std::vector<std::string> *fields,
  std::vector<Field> &result
) {
  std::string data;
  leveldb::Status s = db_->Get(leveldb::ReadOptions(), key, &data);
  if (!s.ok()) {
    return ClientStatus(s);
  }
  if (fields != nullptr) {
    DeserializeRowFilter(&result, data, *fields);
  } else {
    DeserializeRow(&result, data);
  }
  return kOK;
}

DB::Status LeveldbDB::Scan(
  const std::string & /*table*/, const std::string &key, int len,
  const std::vector<std::string> * /*fields*/, std::vector<std::vector<Field>> & /*result*/
) {
  std::vector<std::string> keys;
  std::vector<std::string> values;
#ifdef YCSB_KV_LOG
  if (scan_verifier_) {
    const auto status = db_->ScanFromSnapshot(*fixed_snapshot_, key, len, &keys, &values);
    const bool armed  = !crash_armed_file_.empty() && std::filesystem::exists(crash_armed_file_);
    if (status.ok()) {
      try {
        scan_verifier_->CheckRange(key, len, keys, values);
      } catch (const std::exception &e) {
        if (scan_mismatches_.fetch_add(1, std::memory_order_relaxed) == 0) {
          std::cerr << "KV_LOG_SCAN_MISMATCH " << e.what() << '\n';
        }
        ycsbc::stop_requested.store(true, std::memory_order_relaxed);
        return kError;
      }
      if (!armed) {
        const uint64_t ops = scan_verified_ops_.fetch_add(1, std::memory_order_relaxed) + 1;
        PublishScanCount(snapshot_ready_file_, ops);
      }
      return kOK;
    }
    if (
      armed && status.IsUnavailableView() &&
      scan_mismatches_.load(std::memory_order_relaxed) == 0 &&
      scan_pre_crash_errors_.load(std::memory_order_relaxed) == 0
    ) {
      scan_crash_interrupted_.store(true, std::memory_order_relaxed);
      ycsbc::stop_requested.store(true, std::memory_order_relaxed);
      return kOK;
    }
    if (scan_pre_crash_errors_.fetch_add(1, std::memory_order_relaxed) == 0) {
      std::cerr << "KV_LOG_SCAN_ERROR armed=" << armed << " status=" << status.ToString() << '\n';
    }
    ycsbc::stop_requested.store(true, std::memory_order_relaxed);
    return ClientStatus(status);
  }
#endif
  const auto status = db_->Scan({}, key, len, &keys, &values);
  return ClientStatus(status);
}

DB::Status LeveldbDB::Update(
  const std::string & /*table*/, const std::string &key, std::vector<Field> &values
) {
  std::string data;
#ifdef YCSB_KV_LOG
  return LoggedWrite(key, &data, [&] {
    data.clear();
#endif
    leveldb::Status s = db_->Get(leveldb::ReadOptions(), key, &data);
    if (!s.ok()) {
      return ClientStatus(s);
    }
    std::vector<Field> current_values;
    DeserializeRow(&current_values, data);
    for (Field &new_field : values) {
      [[maybe_unused]] bool found = false;
      for (Field &cur_field : current_values) {
        if (cur_field.name == new_field.name) {
          found           = true;
          cur_field.value = new_field.value;
          break;
        }
      }
      assert(found);
    }
    leveldb::WriteOptions wopt;

    data.clear();
    SerializeRow(current_values, &data);

    return ClientStatus(db_->Put(wopt, key, data));
#ifdef YCSB_KV_LOG
  });
#endif
}

DB::Status LeveldbDB::Insert(
  const std::string &table, const std::string &key, std::vector<Field> &values
) {
  std::string data;
  SerializeRow(values, &data);
#ifdef YCSB_KV_LOG
  return LoggedWrite(key, &data, [&] {
    return ClientStatus(db_->Put({}, key, data));
  });
#else
  return ClientStatus(db_->Put({}, key, data));
#endif
}

DB::Status LeveldbDB::Delete(const std::string &table, const std::string &key) {
  leveldb::WriteOptions wopt;
#ifdef YCSB_KV_LOG
  return LoggedWrite(key, nullptr, [&] {
    return ClientStatus(db_->Delete(wopt, key));
  });
#else
  return ClientStatus(db_->Delete(wopt, key));
#endif
}

const bool registered = DBFactory::RegisterDB("leveldb", []() -> DB * {
  return new LeveldbDB;
});

}  // namespace ycsbc
