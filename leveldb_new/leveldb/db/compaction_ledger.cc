#include "db/compaction_ledger.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <utility>

#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/file_number_lease.h"
#include "leveldb/env.h"
#include "util/coding.h"

namespace leveldb {
namespace {

constexpr uint8_t kReserveRecord = 1;
constexpr uint8_t kCommittedRecord = 2;
constexpr uint8_t kAbortedRecord = 3;
constexpr uint8_t kCursorRecord = 4;
constexpr uint8_t kLeaseRecord = 5;
constexpr uint8_t kWatermarkRecord = 6;
constexpr uint32_t kNoLevel = std::numeric_limits<uint32_t>::max();

void AppendRecordHeader(std::string* record, uint8_t type, uint64_t job_id,
                        uint64_t attempt, uint32_t source_level,
                        uint32_t file_count) {
  record->push_back(static_cast<char>(type));
  PutVarint64(record, job_id);
  PutVarint64(record, 1);
  PutVarint64(record, attempt);
  PutVarint32(record, source_level);
  PutVarint32(record, file_count);
}

std::string EncodeReserve(const ReserveRequest& req) {
  std::string record;
  AppendRecordHeader(&record, kReserveRecord, req.job_id, req.attempt,
                     static_cast<uint32_t>(req.source_level),
                     static_cast<uint32_t>(req.input_files.size()));
  for (uint64_t file_number : req.input_files) {
    PutVarint64(&record, file_number);
  }
  PutLengthPrefixedSlice(&record, Slice(req.source_write.lo));
  PutLengthPrefixedSlice(&record, Slice(req.source_write.hi));

  if (req.output_write.level < 0) {
    PutVarint32(&record, kNoLevel);
  } else {
    PutVarint32(&record, static_cast<uint32_t>(req.output_write.level));
    PutLengthPrefixedSlice(&record, Slice(req.output_write.lo));
    PutLengthPrefixedSlice(&record, Slice(req.output_write.hi));
  }

  if (req.grandparent_read.level < 0) {
    PutVarint32(&record, kNoLevel);
  } else {
    PutVarint32(&record, static_cast<uint32_t>(req.grandparent_read.level));
    PutLengthPrefixedSlice(&record, Slice(req.grandparent_read.lo));
    PutLengthPrefixedSlice(&record, Slice(req.grandparent_read.hi));
  }
  PutVarint32(&record, req.shard_id);
  PutVarint32(&record, req.owner_node_id);
  PutVarint32(&record, req.is_l0_intra ? 1u : 0u);
  return record;
}

std::string EncodeRelease(uint64_t job_id, uint64_t attempt, bool committed) {
  std::string record;
  AppendRecordHeader(&record, committed ? kCommittedRecord : kAbortedRecord,
                     job_id, attempt, 0, 0);
  PutLengthPrefixedSlice(&record, Slice());
  PutLengthPrefixedSlice(&record, Slice());
  PutVarint32(&record, kNoLevel);
  PutVarint32(&record, kNoLevel);
  return record;
}

// u8 type=4 | u32 shard_id (varint) | length-prefixed cursor bytes.
std::string EncodeCursor(uint32_t shard_id, const Slice& cursor_encoded) {
  std::string record;
  record.push_back(static_cast<char>(kCursorRecord));
  PutVarint32(&record, shard_id);
  PutLengthPrefixedSlice(&record, cursor_encoded);
  return record;
}

bool DecodeCursor(const Slice& encoded, uint32_t* shard_id,
                  Slice* cursor_encoded) {
  Slice input = encoded;
  if (input.empty()) {
    return false;
  }
  if (static_cast<uint8_t>(input[0]) != kCursorRecord) {
    return false;
  }
  input.remove_prefix(1);
  if (!GetVarint32(&input, shard_id)) {
    return false;
  }
  if (*shard_id >= kPlannerShardCount) {
    return false;
  }
  if (!GetLengthPrefixedSlice(&input, cursor_encoded)) {
    return false;
  }
  return input.empty();
}

std::string EncodeLease(uint64_t start, uint64_t count,
                        ProcessIdentity requester) {
  std::string record;
  record.push_back(static_cast<char>(kLeaseRecord));
  PutVarint64(&record, start);
  PutVarint64(&record, count);
  PutVarint32(&record, requester.physical_node_id);
  PutVarint64(&record, requester.boot_inc);
  return record;
}

// u8 type=6 | u64 next_file_number (varint).
std::string EncodeWatermark(uint64_t next) {
  std::string record;
  record.push_back(static_cast<char>(kWatermarkRecord));
  PutVarint64(&record, next);
  return record;
}

class LeaseWatermarkDecoder {
 public:
  explicit LeaseWatermarkDecoder(const Slice& encoded) : input_(encoded) {}

  bool IsType(uint8_t type) {
    Slice peek = input_;
    if (peek.empty() || static_cast<uint8_t>(peek[0]) != type) {
      return false;
    }
    type_ = type;
    started_ = true;
    input_.remove_prefix(1);
    return true;
  }

  bool Lease(RecordedFileNumberLease* lease) {
    assert(type_ == kLeaseRecord && started_);
    uint64_t count;
    if (!GetVarint64(&input_, &lease->range.start) ||
        !GetVarint64(&input_, &count) || count != kFileNumberLeaseCount ||
        lease->range.start > UINT64_MAX - count ||
        !GetVarint32(&input_, &lease->requester.physical_node_id) ||
        !GetVarint64(&input_, &lease->requester.boot_inc) ||
        lease->requester.boot_inc == 0 || !input_.empty()) {
      return false;
    }
    lease->range.limit = lease->range.start + count;
    return true;
  }

  bool Watermark(uint64_t* next) {
    assert(type_ == kWatermarkRecord && started_);
    if (!GetVarint64(&input_, next)) {
      return false;
    }
    return input_.empty();
  }

 private:
  Slice input_;
  uint8_t type_ = 0;
  bool started_ = false;
};

bool DecodeRecord(const Slice& encoded, uint64_t* job_id,
                  ReservationState* state, ReserveRequest* req,
                  uint64_t* attempt) {
  Slice input = encoded;
  if (input.empty()) {
    return false;
  }
  const uint8_t type = static_cast<uint8_t>(input[0]);
  input.remove_prefix(1);
  switch (type) {
    case kReserveRecord:
      *state = ReservationState::kReserved;
      break;
    case kCommittedRecord:
      *state = ReservationState::kCommitted;
      break;
    case kAbortedRecord:
      *state = ReservationState::kAborted;
      break;
    default:
      return false;
  }

  uint64_t epoch = 0;
  uint32_t source_level = 0;
  uint32_t file_count = 0;
  if (!GetVarint64(&input, job_id) || !GetVarint64(&input, &epoch) ||
      !GetVarint64(&input, attempt) || !GetVarint32(&input, &source_level) ||
      !GetVarint32(&input, &file_count)) {
    return false;
  }
  ReserveRequest decoded;
  decoded.job_id = *job_id;
  decoded.epoch = epoch;
  decoded.attempt = *attempt;
  decoded.source_level = static_cast<int>(source_level);
  decoded.input_files.reserve(file_count);
  for (uint32_t i = 0; i < file_count; ++i) {
    uint64_t file_number = 0;
    if (!GetVarint64(&input, &file_number)) {
      return false;
    }
    decoded.input_files.push_back(file_number);
  }

  Slice source_lo;
  Slice source_hi;
  if (!GetLengthPrefixedSlice(&input, &source_lo) ||
      !GetLengthPrefixedSlice(&input, &source_hi)) {
    return false;
  }
  decoded.source_write = {source_lo.ToString(), source_hi.ToString(),
                          decoded.source_level, false};

  uint32_t output_level = 0;
  if (!GetVarint32(&input, &output_level)) {
    return false;
  }
  if (output_level == kNoLevel) {
    decoded.output_write.level = -1;
  } else {
    Slice output_lo;
    Slice output_hi;
    if (!GetLengthPrefixedSlice(&input, &output_lo) ||
        !GetLengthPrefixedSlice(&input, &output_hi)) {
      return false;
    }
    decoded.output_write = {output_lo.ToString(), output_hi.ToString(),
                            static_cast<int>(output_level), false};
  }

  uint32_t grandparent_level = 0;
  if (!GetVarint32(&input, &grandparent_level)) {
    return false;
  }
  if (grandparent_level == kNoLevel) {
    decoded.grandparent_read.level = -1;
  } else {
    Slice grandparent_lo;
    Slice grandparent_hi;
    if (!GetLengthPrefixedSlice(&input, &grandparent_lo) ||
        !GetLengthPrefixedSlice(&input, &grandparent_hi)) {
      return false;
    }
    decoded.grandparent_read = {grandparent_lo.ToString(),
                                grandparent_hi.ToString(),
                                static_cast<int>(grandparent_level), true};
  }
  if (type == kReserveRecord) {
    uint32_t shard_id = 0;
    uint32_t owner_node_id = 0;
    if (!GetVarint32(&input, &shard_id) ||
        !GetVarint32(&input, &owner_node_id)) {
      return false;
    }
    decoded.shard_id = shard_id;
    decoded.owner_node_id = owner_node_id;
    uint32_t flags = 0;
    if (!GetVarint32(&input, &flags)) {
      return false;
    }
    decoded.is_l0_intra = (flags & 1u) != 0;
    decoded.source_write.is_l0_intra = decoded.is_l0_intra;
  }
  if (!input.empty()) {
    return false;
  }
  if (req != nullptr && type == kReserveRecord) {
    *req = decoded;
  }
  return true;
}

class LedgerReporter final : public log::Reader::Reporter {
 public:
  void Corruption(size_t /*bytes*/, const Status& status) override {
    corrupted_ = true;
    if (!status.IsCorruption() && read_status_.ok()) {
      read_status_ = status;
    }
  }

  bool corrupted() const { return corrupted_; }
  const Status& read_status() const { return read_status_; }

 private:
  bool corrupted_ = false;
  Status read_status_;
};

}  // namespace

CompactionLedger::CompactionLedger(Env* env, std::string fname)
    : env_(env), fname_(std::move(fname)) {}

CompactionLedger::~CompactionLedger() {
  delete writer_;
  writer_ = nullptr;
  if (dest_ != nullptr) {
    dest_->Close();
    delete dest_;
    dest_ = nullptr;
  }
}

Status CompactionLedger::OpenForAppend() {
  if (writer_ != nullptr) {
    return Status::OK();
  }

  uint64_t file_size = 0;
  Status status = env_->GetFileSize(fname_, &file_size);
  if (!status.ok() && !status.IsNotFound()) {
    return status;
  }

  WritableFile* dest = nullptr;
  status = env_->NewAppendableFile(fname_, &dest);
  if (!status.ok()) {
    return status;
  }
  dest_ = dest;
  writer_ = new log::Writer(dest_, file_size);
  return Status::OK();
}

Status CompactionLedger::AppendReserve(const ReserveRequest& req) {
  if (writer_ == nullptr) {
    return Status::InvalidArgument("compaction ledger is not open");
  }
  const std::string record = EncodeReserve(req);
  return writer_->AddRecord(record);
}

Status CompactionLedger::AppendRelease(uint64_t job_id, uint64_t attempt,
                                       bool committed) {
  if (writer_ == nullptr) {
    return Status::InvalidArgument("compaction ledger is not open");
  }
  const std::string record = EncodeRelease(job_id, attempt, committed);
  return writer_->AddRecord(record);
}

Status CompactionLedger::AppendCursor(uint32_t shard_id,
                                      const Slice& cursor_encoded) {
  if (writer_ == nullptr) {
    return Status::InvalidArgument("compaction ledger is not open");
  }
  if (shard_id >= kPlannerShardCount) {
    return Status::InvalidArgument("planner shard id out of range");
  }
  const std::string record = EncodeCursor(shard_id, cursor_encoded);
  return writer_->AddRecord(record);
}

Status CompactionLedger::AppendLease(uint64_t start, uint64_t count,
                                     ProcessIdentity requester) {
  if (writer_ == nullptr) {
    return Status::InvalidArgument("compaction ledger is not open");
  }
  if (count != kFileNumberLeaseCount) {
    return Status::InvalidArgument("file number lease count must be 4096");
  }
  if (requester.boot_inc == 0 || start > UINT64_MAX - count) {
    return Status::InvalidArgument("invalid file number lease");
  }
  const std::string record = EncodeLease(start, count, requester);
  return writer_->AddRecord(record);
}

Status CompactionLedger::Sync() {
  if (dest_ == nullptr) {
    return Status::InvalidArgument("compaction ledger is not open");
  }
  return dest_->Sync();
}

Status CompactionLedger::Recover(
    std::vector<std::pair<uint64_t, ReservationState>>* out_last,
    std::vector<std::string>* out_cursors, uint64_t* out_file_number_hi,
    std::vector<RecoveredReservation>* out_jobs,
    std::vector<RecordedFileNumberLease>* out_leases) {
  if (out_last == nullptr) {
    return Status::InvalidArgument("null compaction ledger recovery output");
  }
  out_last->clear();
  if (out_leases != nullptr) out_leases->clear();
  std::map<uint32_t, std::string> cursors;
  const bool collect_cursors = (out_cursors != nullptr);
  uint64_t file_number_hi = 0;
  const bool collect_hi = (out_file_number_hi != nullptr);

  SequentialFile* file = nullptr;
  Status status = env_->NewSequentialFile(fname_, &file);
  if (!status.ok()) {
    if (status.IsNotFound()) {
      if (collect_cursors) {
        out_cursors->assign(kPlannerShardCount, "");
      }
      if (collect_hi) {
        *out_file_number_hi = file_number_hi;
      }
      return Status::OK();
    }
    return status;
  }

  LedgerReporter reporter;
  log::Reader reader(file, &reporter, true /*checksum*/, 0);
  struct JobReplay {
    ReservationState state = ReservationState::kAborted;
    uint64_t attempt = 0;
    ReserveRequest req;
    bool has_req = false;
  };
  std::map<uint64_t, JobReplay> last;
  std::string scratch;
  Slice record;
  while (reader.ReadRecord(&record, &scratch)) {
    if (reporter.corrupted()) {
      break;
    }
    // type=4 cursor / type=5 lease / type=6 watermark are scheduling records,
    // not corruption. Job-type records keep the existing decode; anything
    // else after a valid prefix is a torn tail.
    if (!record.empty()) {
      const uint8_t type = static_cast<uint8_t>(record[0]);
      if (type == kCursorRecord) {
        LeaseWatermarkDecoder decoder(record);
        uint32_t shard_id = 0;
        Slice cursor;
        if (!decoder.IsType(kCursorRecord) ||
            !DecodeCursor(record, &shard_id, &cursor)) {
          break;
        }
        if (collect_cursors) {
          cursors[shard_id] = cursor.ToString();
        }
        continue;
      }
      if (type == kLeaseRecord) {
        LeaseWatermarkDecoder decoder(record);
        RecordedFileNumberLease lease;
        if (!decoder.IsType(kLeaseRecord) || !decoder.Lease(&lease)) break;
        if (collect_hi) {
          file_number_hi = std::max(file_number_hi, lease.range.limit);
        }
        if (out_leases != nullptr) out_leases->push_back(lease);
        continue;
      }
      if (type == kWatermarkRecord) {
        LeaseWatermarkDecoder decoder(record);
        uint64_t next = 0;
        if (!decoder.IsType(kWatermarkRecord) || !decoder.Watermark(&next)) {
          break;
        }
        if (collect_hi) {
          file_number_hi = std::max(file_number_hi, next);
        }
        continue;
      }
    }
    uint64_t job_id = 0;
    uint64_t attempt = 0;
    ReservationState state = ReservationState::kAborted;
    ReserveRequest req;
    if (!DecodeRecord(record, &job_id, &state, &req, &attempt)) {
      break;
    }
    JobReplay& slot = last[job_id];
    if (state == ReservationState::kReserved) {
      if (!slot.has_req || attempt >= slot.attempt) {
        slot.req = req;
        slot.has_req = true;
        slot.attempt = attempt;
        slot.state = ReservationState::kReserved;
      }
    } else if (attempt >= slot.attempt) {
      slot.state = state;
      slot.attempt = attempt;
    }
  }
  delete file;

  if (!reporter.read_status().ok()) {
    return reporter.read_status();
  }
  out_last->reserve(last.size());
  for (const auto& [job_id, replay] : last) {
    out_last->emplace_back(job_id, replay.state);
  }
  if (out_jobs != nullptr) {
    out_jobs->clear();
    out_jobs->reserve(last.size());
    for (const auto& [job_id, replay] : last) {
      RecoveredReservation recovered;
      recovered.req = replay.req;
      recovered.req.job_id = job_id;
      recovered.req.attempt = replay.attempt;
      recovered.state = replay.state;
      out_jobs->push_back(recovered);
    }
  }
  if (collect_cursors) {
    out_cursors->assign(kPlannerShardCount, "");
    for (const auto& [shard_id, cursor] : cursors) {
      (*out_cursors)[shard_id] = cursor;
    }
  }
  if (collect_hi) {
    *out_file_number_hi = file_number_hi;
  }
  return Status::OK();
}

Status CompactionLedger::RotateWithCheckpoint(
    uint64_t file_number_watermark,
    const std::vector<std::pair<uint32_t, std::string>>& shard_cursors) {
  const std::string tmp_name = fname_ + ".checkpoint.tmp";
  WritableFile* tmp_file = nullptr;
  Status s = env_->NewWritableFile(tmp_name, &tmp_file);
  if (s.ok()) {
    log::Writer tmp_writer(tmp_file);
    s = tmp_writer.AddRecord(EncodeWatermark(file_number_watermark));
    for (const auto& [shard_id, cursor] : shard_cursors) {
      if (!s.ok()) break;
      if (!cursor.empty()) {
        if (shard_id >= kPlannerShardCount) {
          s = Status::InvalidArgument("planner shard id out of range");
        } else {
          s = tmp_writer.AddRecord(EncodeCursor(shard_id, Slice(cursor)));
        }
      }
    }
    if (s.ok()) s = tmp_file->Sync();
    if (s.ok()) s = tmp_file->Close();
  }
  delete tmp_file;
  if (!s.ok()) {
    env_->RemoveFile(tmp_name);
    return s;
  }

  delete writer_;
  writer_ = nullptr;
  if (dest_ != nullptr) {
    s = dest_->Close();
    delete dest_;
    dest_ = nullptr;
  }
  if (s.ok()) s = env_->RenameFile(tmp_name, fname_);
  if (!s.ok()) {
    env_->RemoveFile(tmp_name);
    OpenForAppend();
    return s;
  }
  return OpenForAppend();
}

}  // namespace leveldb
