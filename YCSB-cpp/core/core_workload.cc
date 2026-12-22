//
//  core_workload.cc
//  YCSB-cpp
//
//  Copyright (c) 2020 Youngjae Lee <ls4154.lee@gmail.com>.
//  Copyright (c) 2014 Jinglei Ren <jinglei@ren.systems>.
//  Modifications Copyright 2023 Chengye YU <yuchengye2013 AT outlook.com>.
//

#include "core_workload.h"
#include "const_generator.h"
#include "core/client.h"
#include "random_byte_generator.h"
#include "scrambled_zipfian_generator.h"
#include "skewed_latest_generator.h"
#include "thread_safe_printx.h"
#include "uniform_generator.h"
#include "utils/utils.h"
#include "zipfian_generator.h"
#include <algorithm>
#include <atomic>
#include <boost/lockfree/queue.hpp>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <condition_variable>
#include <fstream>
#include <gsl/assert>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

using std::string;
using ycsbc::CoreWorkload;

std::atomic<int> g_change_hot_sport{0};

const char *ycsbc::kOperationString[ycsbc::MAXOPTYPE] = {
  "INSERT",
  "READ",
  "UPDATE",
  "SCAN",
  "READMODIFYWRITE",
  "DELETE",
  "INSERT-FAILED",
  "READ-FAILED",
  "UPDATE-FAILED",
  "SCAN-FAILED",
  "READMODIFYWRITE-FAILED",
  "DELETE-FAILED"
};

const string CoreWorkload::TABLENAME_PROPERTY                  = "table";
const string CoreWorkload::TABLENAME_DEFAULT                   = "usertable";

const string CoreWorkload::FIELD_COUNT_PROPERTY                = "fieldcount";
const string CoreWorkload::FIELD_COUNT_DEFAULT                 = "10";

const string CoreWorkload::FIELD_LENGTH_DISTRIBUTION_PROPERTY  = "field_len_dist";
const string CoreWorkload::FIELD_LENGTH_DISTRIBUTION_DEFAULT   = "constant";

const string CoreWorkload::FIELD_LENGTH_PROPERTY               = "fieldlength";
const string CoreWorkload::FIELD_LENGTH_DEFAULT                = "100";

const string CoreWorkload::READ_ALL_FIELDS_PROPERTY            = "readallfields";
const string CoreWorkload::READ_ALL_FIELDS_DEFAULT             = "true";

const string CoreWorkload::WRITE_ALL_FIELDS_PROPERTY           = "writeallfields";
const string CoreWorkload::WRITE_ALL_FIELDS_DEFAULT            = "false";

const string CoreWorkload::READ_PROPORTION_PROPERTY            = "readproportion";
const string CoreWorkload::READ_PROPORTION_DEFAULT             = "0.95";

const string CoreWorkload::UPDATE_PROPORTION_PROPERTY          = "updateproportion";
const string CoreWorkload::UPDATE_PROPORTION_DEFAULT           = "0.05";

const string CoreWorkload::INSERT_PROPORTION_PROPERTY          = "insertproportion";
const string CoreWorkload::INSERT_PROPORTION_DEFAULT           = "0.0";

const string CoreWorkload::SCAN_PROPORTION_PROPERTY            = "scanproportion";
const string CoreWorkload::SCAN_PROPORTION_DEFAULT             = "0.0";

const string CoreWorkload::DELETE_PROPORTION_PROPERTY          = "deleteproportion";
const string CoreWorkload::DELETE_PROPORTION_DEFAULT           = "0.0";

const string CoreWorkload::READMODIFYWRITE_PROPORTION_PROPERTY = "readmodifywriteproportion";
const string CoreWorkload::READMODIFYWRITE_PROPORTION_DEFAULT  = "0.0";

const string CoreWorkload::REQUEST_DISTRIBUTION_PROPERTY       = "requestdistribution";
const string CoreWorkload::REQUEST_DISTRIBUTION_DEFAULT        = "uniform";

const string CoreWorkload::ZERO_PADDING_PROPERTY               = "zeropadding";
const string CoreWorkload::ZERO_PADDING_DEFAULT                = "1";

const string CoreWorkload::MIN_SCAN_LENGTH_PROPERTY            = "minscanlength";
const string CoreWorkload::MIN_SCAN_LENGTH_DEFAULT             = "1";

const string CoreWorkload::MAX_SCAN_LENGTH_PROPERTY            = "maxscanlength";
const string CoreWorkload::MAX_SCAN_LENGTH_DEFAULT             = "1000";

const string CoreWorkload::SCAN_LENGTH_DISTRIBUTION_PROPERTY   = "scanlengthdistribution";
const string CoreWorkload::SCAN_LENGTH_DISTRIBUTION_DEFAULT    = "uniform";

const string CoreWorkload::INSERT_ORDER_PROPERTY               = "insertorder";
const string CoreWorkload::INSERT_ORDER_DEFAULT                = "hashed";

const string CoreWorkload::INSERT_START_PROPERTY               = "insertstart";
const string CoreWorkload::INSERT_START_DEFAULT                = "0";

const string CoreWorkload::RECORD_COUNT_PROPERTY               = "recordcount";
const string CoreWorkload::OPERATION_COUNT_PROPERTY            = "operationcount";

const std::string CoreWorkload::FIELD_NAME_PREFIX              = "fieldnameprefix";
const std::string CoreWorkload::FIELD_NAME_PREFIX_DEFAULT      = "field";

const std::string CoreWorkload::ZIPFIAN_CONST_PROPERTY         = "zipfian_const";

namespace ycsbc {

void CoreWorkload::Init(const utils::Properties &p, uint64_t uniform_seed) {
  const auto trace = p.GetProperty("trace", "false");
  use_trace        = trace != "false" && trace != "off";
  thread_safe_print::ThreadSafePrintLine("use_trace: ", use_trace);
  trace_file_list.clear();
  std::istringstream files(p.GetProperty("trace_files", ""));
  std::string file;
  while (std::getline(files, file, ',')) {
    if (!file.empty()) {
      trace_file_list.push_back(file);
    }
  }
  if (use_trace && trace_file_list.empty()) {
    throw utils::Exception("trace_files must not be empty when trace is enabled");
  }

  table_name_          = p.GetProperty(TABLENAME_PROPERTY, TABLENAME_DEFAULT);

  field_count_         = std::stoi(p.GetProperty(FIELD_COUNT_PROPERTY, FIELD_COUNT_DEFAULT));
  field_prefix_        = p.GetProperty(FIELD_NAME_PREFIX, FIELD_NAME_PREFIX_DEFAULT);
  field_len_generator_ = GetFieldLenGenerator(p);

  double read_proportion =
    std::stod(p.GetProperty(READ_PROPORTION_PROPERTY, READ_PROPORTION_DEFAULT));
  double update_proportion =
    std::stod(p.GetProperty(UPDATE_PROPORTION_PROPERTY, UPDATE_PROPORTION_DEFAULT));
  double insert_proportion =
    std::stod(p.GetProperty(INSERT_PROPORTION_PROPERTY, INSERT_PROPORTION_DEFAULT));
  double scan_proportion =
    std::stod(p.GetProperty(SCAN_PROPORTION_PROPERTY, SCAN_PROPORTION_DEFAULT));
  double delete_proportion =
    std::stod(p.GetProperty(DELETE_PROPORTION_PROPERTY, DELETE_PROPORTION_DEFAULT));
  double readmodifywrite_proportion = std::stod(
    p.GetProperty(READMODIFYWRITE_PROPORTION_PROPERTY, READMODIFYWRITE_PROPORTION_DEFAULT)
  );

  record_count_ = std::stoi(p.GetProperty(RECORD_COUNT_PROPERTY));
  std::string request_dist =
    p.GetProperty(REQUEST_DISTRIBUTION_PROPERTY, REQUEST_DISTRIBUTION_DEFAULT);
  int min_scan_len = std::stoi(p.GetProperty(MIN_SCAN_LENGTH_PROPERTY, MIN_SCAN_LENGTH_DEFAULT));
  int max_scan_len = std::stoi(p.GetProperty(MAX_SCAN_LENGTH_PROPERTY, MAX_SCAN_LENGTH_DEFAULT));
  std::string scan_len_dist =
    p.GetProperty(SCAN_LENGTH_DISTRIBUTION_PROPERTY, SCAN_LENGTH_DISTRIBUTION_DEFAULT);
  int insert_start = std::stoi(p.GetProperty(INSERT_START_PROPERTY, INSERT_START_DEFAULT));
  zero_padding_    = std::stoi(p.GetProperty(ZERO_PADDING_PROPERTY, ZERO_PADDING_DEFAULT));

  read_all_fields_ =
    utils::StrToBool(p.GetProperty(READ_ALL_FIELDS_PROPERTY, READ_ALL_FIELDS_DEFAULT));
  write_all_fields_ =
    utils::StrToBool(p.GetProperty(WRITE_ALL_FIELDS_PROPERTY, WRITE_ALL_FIELDS_DEFAULT));
  dataintegrity_       = utils::StrToBool(p.GetProperty("dataintegrity", "false"));
  integrity_field_len_ = std::stoi(p.GetProperty(FIELD_LENGTH_PROPERTY, FIELD_LENGTH_DEFAULT));
  if (dataintegrity_ && !read_all_fields_) {
    throw utils::Exception("dataintegrity requires readallfields=true");
  }
  thread_safe_print::ThreadSafePrintLine("dataintegrity: ", dataintegrity_);

  ordered_inserts_ = p.GetProperty(INSERT_ORDER_PROPERTY, INSERT_ORDER_DEFAULT) != "hashed";

  if (read_proportion > 0) {
    op_chooser_.AddValue(READ, read_proportion);
  }
  if (update_proportion > 0) {
    op_chooser_.AddValue(UPDATE, update_proportion);
  }
  if (insert_proportion > 0) {
    op_chooser_.AddValue(INSERT, insert_proportion);
  }
  if (scan_proportion > 0) {
    op_chooser_.AddValue(SCAN, scan_proportion);
  }
  if (delete_proportion > 0) {
    op_chooser_.AddValue(DELETE, delete_proportion);
  }
  if (readmodifywrite_proportion > 0) {
    op_chooser_.AddValue(READMODIFYWRITE, readmodifywrite_proportion);
  }

  insert_key_sequence_             = new CounterGenerator(insert_start);
  transaction_insert_key_sequence_ = new AcknowledgedCounterGenerator(record_count_);

  if (request_dist == "uniform") {
    key_chooser_ = new UniformGenerator(0, record_count_ - 1, uniform_seed);
  } else if (request_dist == "zipfian") {
    // If the number of keys changes, we don't want to change popular keys.
    // So we construct the scrambled zipfian generator with a keyspace
    // that is larger than what exists at the beginning of the test.
    // If the generator picks a key that is not inserted yet, we just ignore it
    // and pick another key.
    int op_count = std::stoi(p.GetProperty(OPERATION_COUNT_PROPERTY));
    int new_keys = (int)(op_count * insert_proportion * 2);  // a fudge factor
    if (p.ContainsKey(ZIPFIAN_CONST_PROPERTY)) {
      double zipfian_const = std::stod(p.GetProperty(ZIPFIAN_CONST_PROPERTY));
      key_chooser_ = new ScrambledZipfianGenerator(0, record_count_ + new_keys - 1, zipfian_const);
    } else {
      key_chooser_ = new ScrambledZipfianGenerator(record_count_ + new_keys);
    }
  } else if (request_dist == "latest") {
    key_chooser_ = new SkewedLatestGenerator(*transaction_insert_key_sequence_);
  } else {
    throw utils::Exception("Unknown request distribution: " + request_dist);
  }

  field_chooser_ = new UniformGenerator(0, field_count_ - 1);

  if (scan_len_dist == "uniform") {
    scan_len_chooser_ = new UniformGenerator(min_scan_len, max_scan_len);
  } else if (scan_len_dist == "zipfian") {
    scan_len_chooser_ = new ZipfianGenerator(min_scan_len, max_scan_len);
  } else {
    throw utils::Exception("Distribution not allowed for scan length: " + scan_len_dist);
  }
}

ycsbc::Generator<uint64_t> *CoreWorkload::GetFieldLenGenerator(const utils::Properties &p) {
  string field_len_dist =
    p.GetProperty(FIELD_LENGTH_DISTRIBUTION_PROPERTY, FIELD_LENGTH_DISTRIBUTION_DEFAULT);
  int field_len = std::stoi(p.GetProperty(FIELD_LENGTH_PROPERTY, FIELD_LENGTH_DEFAULT));
  if (field_len_dist == "constant") {
    return new ConstGenerator(field_len);
  } else if (field_len_dist == "uniform") {
    return new UniformGenerator(1, field_len);
  } else if (field_len_dist == "zipfian") {
    return new ZipfianGenerator(1, field_len);
  } else {
    throw utils::Exception("Unknown field length distribution: " + field_len_dist);
  }
}

std::string CoreWorkload::BuildKeyName(uint64_t key_num) {
  if (!ordered_inserts_) {
    key_num = utils::Hash(key_num);
  }
  std::string prekey = "user";
  std::string value  = std::to_string(key_num);
  int fill           = std::max(0, zero_padding_ - static_cast<int>(value.size()));
  return prekey.append(fill, '0').append(value);
}

void CoreWorkload::BuildValues(std::vector<ycsbc::DB::Field> &values) {
  for (int i = 0; i < field_count_; ++i) {
    values.emplace_back();
    ycsbc::DB::Field &field = values.back();
    field.name.append(field_prefix_).append(std::to_string(i));
    uint64_t len = field_len_generator_->Next();
    field.value.reserve(len);
    RandomByteGenerator byte_generator;
    std::generate_n(std::back_inserter(field.value), len, [&]() {
      return byte_generator.Next();
    });
  }
}

void CoreWorkload::FillIntegrityField(const std::string &key, int field_i, std::string *out) {
  const uint64_t len = static_cast<uint64_t>(integrity_field_len_);
  out->assign(len, '\0');
  uint64_t h  = 14695981039346656037ULL;
  h          ^= static_cast<uint64_t>(field_i);
  h          *= 1099511628211ULL;
  for (unsigned char c : key) {
    h ^= c;
    h *= 1099511628211ULL;
  }
  for (uint64_t i = 0; i < len; ++i) {
    (*out)[i] = static_cast<char>(' ' + static_cast<unsigned>((h + i * 131ULL) % 95ULL));
  }
}

void CoreWorkload::BuildIntegrityValues(
  const std::string &key, std::vector<ycsbc::DB::Field> &values
) {
  for (int i = 0; i < field_count_; ++i) {
    values.emplace_back();
    ycsbc::DB::Field &field = values.back();
    field.name.append(field_prefix_).append(std::to_string(i));
    FillIntegrityField(key, i, &field.value);
  }
}

bool CoreWorkload::IntegrityMatch(const std::string &key, const std::vector<DB::Field> &got) {
  if (static_cast<int>(got.size()) != field_count_) {
    return false;
  }
  std::string expected;
  for (int i = 0; i < field_count_; ++i) {
    const std::string name = std::string(field_prefix_).append(std::to_string(i));
    FillIntegrityField(key, i, &expected);
    if (got[static_cast<size_t>(i)].name != name || got[static_cast<size_t>(i)].value != expected) {
      return false;
    }
  }
  return true;
}

void CoreWorkload::BuildSingleValue(std::vector<ycsbc::DB::Field> &values) {
  values.emplace_back();
  ycsbc::DB::Field &field = values.back();
  field.name.append(NextFieldName());
  uint64_t len = field_len_generator_->Next();
  field.value.reserve(len);
  RandomByteGenerator byte_generator;
  std::generate_n(std::back_inserter(field.value), len, [&]() {
    return byte_generator.Next();
  });
}

uint64_t CoreWorkload::NextTransactionKeyNum() {
  uint64_t key_num = 0;
  do {  // NOLINT
    key_num = key_chooser_->Next();
  } while (key_num > transaction_insert_key_sequence_->Last());
  return key_num;
}

std::string CoreWorkload::NextFieldName() {
  return std::string(field_prefix_).append(std::to_string(field_chooser_->Next()));
}

struct TraceEntry {
  char op = 0;
  std::string key;
  size_t value_size = 0;
};

std::string MakeTraceValue(size_t value_size) {
  thread_local std::string payload;
  if (payload.size() < value_size) {
    const size_t old_size = payload.size();
    const size_t target   = std::max<size_t>(value_size, size_t{1} << 20);
    payload.resize(target);
    ycsbc::RandomByteGenerator gen;
    for (size_t i = old_size; i < target; ++i) {
      payload[i] = gen.Next();
    }
  }
  return std::string(payload.data(), value_size);
}

bool ParseMixgraphTraceLine(const std::string &raw_line, TraceEntry *out, std::string *error) {
  std::string_view line(raw_line);
  if (!line.empty() && line.back() == '\r') {
    line.remove_suffix(1);
  }
  if (line.size() < 3 || line[1] != ' ') {
    *error = "invalid trace line: " + raw_line;
    return false;
  }
  const char op = line[0];
  if (op == 'g') {
    if (line.find(' ', 2) != std::string_view::npos) {
      *error = "invalid get trace line: " + raw_line;
      return false;
    }
    out->op = 'g';
    out->key.assign(line.data() + 2, line.size() - 2);
    out->value_size = 0;
    return true;
  }
  if (op == 'p') {
    const size_t sep = line.find(' ', 2);
    if (sep == std::string_view::npos || sep == 2 || sep + 1 >= line.size()) {
      *error = "invalid put trace line: " + raw_line;
      return false;
    }
    size_t val_size   = 0;
    const char *begin = line.data() + sep + 1;
    const char *end   = line.data() + line.size();
    const auto parsed = std::from_chars(begin, end, val_size);
    if (parsed.ec != std::errc{} || parsed.ptr != end) {
      *error = "invalid put value_size in trace line: " + raw_line;
      return false;
    }
    out->op = 'p';
    out->key.assign(line.data() + 2, sep - 2);
    out->value_size = val_size;
    return true;
  }
  *error = "unsupported trace op in line: " + raw_line;
  return false;
}

class GetTrace {
 public:
  ~GetTrace() {
    {
      std::lock_guard lock(mtx_);
      terminated_ = true;
    }
    cv_.notify_one();
    if (th_.joinable()) {
      th_.join();
    }
    TraceEntry *entry = nullptr;
    while (trace_lines_.pop(entry)) {
      delete entry;
    }
  }

  explicit GetTrace(std::string trace_file) : trace_file_(std::move(trace_file)) {
    auto stream = std::make_shared<std::ifstream>(trace_file_);
    if (!stream->is_open()) {
      thread_safe_print::ThreadSafePrintLineToStdErr("trace file open failed", trace_file_);
      throw utils::Exception("trace file open failed: " + trace_file_);
    }
    th_ = std::thread([this, stream = std::move(stream)]() {
      pthread_setname_np(pthread_self(), "Trace");
      thread_safe_print::ThreadSafePrintLine("reading trace_file:", trace_file_);
      uint64_t line_cnt = 0;
      std::string line;
      while (std::getline(*stream, line)) {
        line_cnt++;
        if (terminated_) {
          break;
        }
        if (line.empty() || (line.size() == 1 && line[0] == '\r')) {
          continue;
        }
        auto *entry = new TraceEntry();
        std::string parse_err;
        if (!ParseMixgraphTraceLine(line, entry, &parse_err)) {
          delete entry;
          {
            std::lock_guard lock(mtx_);
            error_msg_ = trace_file_ + ":" + std::to_string(line_cnt) + ": " + parse_err;
          }
          thread_safe_print::ThreadSafePrintLineToStdErr(error_msg_);
          trace_end_ = true;
          return;
        }

        while (current_buffer_size_ >= buffer_size_) {
          if (terminated_) {
            delete entry;
            trace_end_ = true;
            return;
          }
          std::unique_lock<std::mutex> lck(mtx_);
          need_more_data_ = false;
          cv_.wait(lck, [this] {
            return need_more_data_ || terminated_ || current_buffer_size_ < buffer_size_;
          });
        }

        bool pushed = false;
        while (!(pushed = trace_lines_.push(entry))) {
          if (terminated_) {
            delete entry;
            trace_end_ = true;
            return;
          }
        }
        if (pushed) {
          current_buffer_size_++;
        }
      }
      thread_safe_print::ThreadSafePrintLine("trace", trace_file_, "ended", line_cnt);
      trace_end_ = true;
    });
  }

  std::unique_ptr<TraceEntry> Next() {
    TraceEntry *entry = nullptr;
    while (!trace_lines_.pop(entry) && !trace_end_) {
      if (current_buffer_size_ == 0) {
        {
          std::unique_lock<std::mutex> lck(mtx_);
          need_more_data_ = true;
        }
        cv_.notify_one();
      }
    }
    if (!entry && !trace_lines_.pop(entry)) {
      std::lock_guard lock(mtx_);
      if (!error_msg_.empty()) {
        throw utils::Exception(error_msg_);
      }
      return nullptr;
    }
    current_buffer_size_--;
    if (current_buffer_size_ < buffer_size_ / 2) {
      {
        std::unique_lock<std::mutex> lck(mtx_);
        need_more_data_ = true;
      }
      cv_.notify_one();
    }
    return std::unique_ptr<TraceEntry>(entry);
  }

 private:
  std::thread th_;
  const size_t buffer_size_    = 500000;

  std::atomic<bool> trace_end_ = false;
  std::string trace_file_;
  boost::lockfree::queue<TraceEntry *> trace_lines_{buffer_size_};
  std::atomic<int64_t> current_buffer_size_{0};

  bool need_more_data_{true};
  std::mutex mtx_;
  std::condition_variable cv_;
  std::string error_msg_;

  std::atomic<bool> terminated_ = false;
};

thread_local GetTrace *g_local_trace = nullptr;
thread_local std::vector<std::unique_ptr<GetTrace>> trace_list;

uint64_t global_num_threads = 0;

std::mutex trace_prepare_mtx;
uint64_t trace_prepare_cnt = 0;
std::condition_variable trace_prepare_cv;

void ResetTraceBarrier(uint64_t num_threads) {
  std::lock_guard<std::mutex> lck(trace_prepare_mtx);
  global_num_threads = num_threads;
  trace_prepare_cnt  = 0;
}

void WaitUntilOtherTracePrepareOK() {
  std::unique_lock<std::mutex> lck(trace_prepare_mtx);
  trace_prepare_cnt++;
  if (trace_prepare_cnt >= global_num_threads) {
    trace_prepare_cv.notify_all();
  } else {
    trace_prepare_cv.wait(lck, [] {
      return trace_prepare_cnt >= global_num_threads;
    });
  }
}

void PrepareTrace(
  const std::vector<std::string> &trace_file_list, int worker, size_t segment, bool single_segment
) {
  if (trace_file_list.empty()) {
    throw utils::Exception("trace_files must not be empty when trace is enabled");
  }
  if (GSL_UNLIKELY(trace_list.empty())) {
    if (single_segment) {
      trace_list.push_back(
        std::make_unique<GetTrace>(trace_file_list.at(segment) + "_" + std::to_string(worker))
      );
    } else {
      trace_list.reserve(trace_file_list.size());
      for (const auto &file : trace_file_list) {
        trace_list.push_back(std::make_unique<GetTrace>(file + "_" + std::to_string(worker)));
      }
    }
    WaitUntilOtherTracePrepareOK();
  }
  g_local_trace = trace_list.at(single_segment ? 0 : segment).get();
}

void ClearThreadTrace() {
  g_local_trace = nullptr;
  trace_list.clear();
}

DB::Status CoreWorkload::DoInsert(DB &db, bool retry) {
  if (use_trace) {
    auto entry = g_local_trace->Next();
    if (!entry || entry->op != 'p') {
      return DB::Status::kError;
    }
    std::vector<DB::Field> fields;
    fields.push_back(DB::Field{"", MakeTraceValue(entry->value_size)});
    auto status = db.Insert(table_name_, entry->key, fields);
    if (retry && status != DB::kOK && status != DB::kOutcomeUnknown) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      status = db.Insert(table_name_, entry->key, fields);
    }
    return status;
  }

  auto key_num          = insert_key_sequence_->Next();
  const std::string key = BuildKeyName(key_num);
  std::vector<DB::Field> fields;
  if (dataintegrity_) {
    BuildIntegrityValues(key, fields);
  } else {
    BuildValues(fields);
  }
  auto status = db.Insert(table_name_, key, fields);
  if (retry && status != DB::kOK && status != DB::kOutcomeUnknown) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    status = db.Insert(table_name_, key, fields);
  }
  return status;
}

DB::Status CoreWorkload::DoTransaction(DB &db) {
  if (use_trace) {
    auto entry = g_local_trace->Next();
    if (!entry) {
      return DB::Status::kError;
    }
    if (entry->op == 'g') {
      std::vector<DB::Field> result;
      return db.Read(table_name_, entry->key, nullptr, result);
    }
    if (entry->op == 'p') {
      std::vector<DB::Field> values;
      values.push_back(DB::Field{"", MakeTraceValue(entry->value_size)});
      return db.Insert(table_name_, entry->key, values);
    }
    return DB::Status::kError;
  }

  DB::Status status{};
  switch (op_chooser_.Next()) {
    case READ:
      status = TransactionRead(db);
      break;
    case UPDATE:
      status = TransactionUpdate(db);
      break;
    case INSERT:
      status = TransactionInsert(db);
      break;
    case SCAN:
      status = TransactionScan(db);
      break;
    case DELETE:
      status = db.Delete(table_name_, BuildKeyName(NextTransactionKeyNum()));
      break;
    case READMODIFYWRITE:
      status = TransactionReadModifyWrite(db);
      break;
    default:
      throw utils::Exception("Operation request is not recognized!");
  }
  return status;
}

DB::Status CoreWorkload::TransactionRead(DB &db) {
  const std::string key = BuildKeyName(NextTransactionKeyNum());
  std::vector<DB::Field> result;
  if (!read_all_fields()) {
    std::vector<std::string> fields;
    fields.push_back(NextFieldName());
    return db.Read(table_name_, key, &fields, result);
  }

  auto ret = db.Read(table_name_, key, nullptr, result);
  if (dataintegrity_) {
    if (ret != DB::kOK || !IntegrityMatch(key, result)) {
      const uint64_t n = integrity_mismatch_.fetch_add(1, std::memory_order_relaxed);
      if (n < 8) {
        thread_safe_print::ThreadSafePrintLineToAllert(
          "DATAINTEGRITY mismatch key=", key, " status=", static_cast<int>(ret),
          " fields=", result.size()
        );
      }
      return ret == DB::kOK ? DB::kError : ret;
    }
    integrity_ok_.fetch_add(1, std::memory_order_relaxed);
  }
  return ret;
}

DB::Status CoreWorkload::TransactionReadModifyWrite(DB &db) {
  uint64_t key_num      = NextTransactionKeyNum();
  const std::string key = BuildKeyName(key_num);
  std::vector<DB::Field> result;

  DB::Status status;
  if (!read_all_fields()) {
    std::vector<std::string> fields;
    fields.push_back(NextFieldName());
    status = db.Read(table_name_, key, &fields, result);
  } else {
    status = db.Read(table_name_, key, nullptr, result);
  }

  if (status != DB::kOK) {
    return status;
  }
  std::vector<DB::Field> values;
  if (write_all_fields()) {
    BuildValues(values);
  } else {
    BuildSingleValue(values);
  }
  return db.Update(table_name_, key, values);
}

DB::Status CoreWorkload::TransactionScan(DB &db) {
  uint64_t key_num = NextTransactionKeyNum();
  std::string key  = BuildKeyName(key_num);
  int len          = static_cast<int>(scan_len_chooser_->Next());
  std::vector<std::vector<DB::Field>> result;
  return db.Scan(table_name_, key, len, nullptr, result);
}

DB::Status CoreWorkload::TransactionUpdate(DB &db) {
  uint64_t key_num      = NextTransactionKeyNum();
  const std::string key = BuildKeyName(key_num);
  std::vector<DB::Field> values;

  BuildValues(values);
  return db.Insert(table_name_, key, values);
}

DB::Status CoreWorkload::TransactionInsert(DB &db) {
  uint64_t key_num      = transaction_insert_key_sequence_->Next();
  const std::string key = BuildKeyName(key_num);
  std::vector<DB::Field> values;
  BuildValues(values);
  DB::Status s = db.Insert(table_name_, key, values);
  if (s == DB::kOK) {
    transaction_insert_key_sequence_->Acknowledge(key_num);
  }
  return s;
}

}  // namespace ycsbc
