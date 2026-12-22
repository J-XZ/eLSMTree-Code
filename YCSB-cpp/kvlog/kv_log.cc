#include "kv_log.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fstream>
#include <functional>
#include <stdexcept>
#include <system_error>

namespace ycsbc {
namespace {

constexpr std::string_view kMagic = "ELSMKV01";
constexpr size_t kBufferSize      = 4 * 1024 * 1024;
constexpr uint8_t kPut            = 1;
constexpr uint8_t kDelete         = 2;
constexpr size_t kHeaderSize      = 1 + 2 * sizeof(uint32_t);

void CheckMagic(std::istream &input) {
  char magic[kMagic.size()];
  if (!input.read(magic, sizeof(magic)) || std::string_view(magic, sizeof(magic)) != kMagic) {
    throw std::runtime_error("invalid KV log header");
  }
}

std::string DisplayKey(std::string_view key) {
  constexpr char hex[] = "0123456789abcdef";
  std::string out      = "\"";
  for (unsigned char c : key.substr(0, 128)) {
    if (c >= 32 && c < 127 && c != '\\' && c != '"') {
      out += c;
    } else {
      out += "\\x";
      out += hex[c >> 4];
      out += hex[c & 15];
    }
  }
  return out + (key.size() > 128 ? "...\"" : "\"");
}

}  // namespace

KvLogWriter::KvLogWriter(const std::string &path) : buffer_(kBufferSize) {
  const int flags    = O_WRONLY | O_CREAT | O_APPEND;
  int fd             = open(path.c_str(), flags | O_EXCL, 0644);
  const bool created = fd >= 0;
  if (!created && errno == EEXIST) {
    std::ifstream input(path, std::ios::binary);
    CheckMagic(input);
    fd = open(path.c_str(), O_WRONLY | O_APPEND);
  }
  if (fd < 0) {
    throw std::system_error(errno, std::generic_category(), path);
  }
  file_ = fdopen(fd, "ab");
  if (!file_) {
    const int error = errno;
    close(fd);
    throw std::system_error(error, std::generic_category(), path);
  }
  if (
    setvbuf(file_, buffer_.data(), _IOFBF, buffer_.size()) != 0 ||
    (created &&
     (fwrite(kMagic.data(), 1, kMagic.size(), file_) != kMagic.size() || fflush(file_) != 0))
  ) {
    fclose(file_);
    throw std::runtime_error("cannot initialize KV log " + path);
  }
}

KvLogWriter::~KvLogWriter() {
  if (file_) {
    try {
      Close();
    } catch (const std::exception &error) {
      std::fprintf(stderr, "%s\n", error.what());
    }
  }
}

std::unique_lock<std::mutex> KvLogWriter::LockKey(std::string_view key) {
  return std::unique_lock<std::mutex>(stripes_[std::hash<std::string_view>{}(key) & 4095]);
}

void KvLogWriter::Put(std::string_view key, std::string_view value) { Append(kPut, key, value); }

void KvLogWriter::Delete(std::string_view key) { Append(kDelete, key, {}); }

void KvLogWriter::Append(uint8_t op, std::string_view key, std::string_view value) {
  if (key.size() > UINT32_MAX || value.size() > UINT32_MAX) {
    throw std::length_error("KV log record exceeds uint32 length");
  }
  const uint32_t lengths[] = {uint32_t(key.size()), uint32_t(value.size())};
  char header[kHeaderSize];
  header[0] = static_cast<char>(op);
  std::memcpy(header + 1, lengths, sizeof(lengths));
  std::lock_guard<std::mutex> lock(append_mutex_);
  if (
    !file_ || ferror(file_) || fwrite(header, 1, sizeof(header), file_) != sizeof(header) ||
    (!key.empty() && fwrite(key.data(), 1, key.size(), file_) != key.size()) ||
    (!value.empty() && fwrite(value.data(), 1, value.size(), file_) != value.size()) ||
    ferror(file_)
  ) {
    throw std::runtime_error("KV log append failed");
  }
}

void KvLogWriter::FlushLocked() {
  if (!file_ || ferror(file_) || fflush(file_) != 0 || fsync(fileno(file_)) != 0) {
    throw std::runtime_error("KV log flush/fsync failed");
  }
}

void KvLogWriter::Flush() {
  std::lock_guard<std::mutex> lock(append_mutex_);
  FlushLocked();
}

void KvLogWriter::Close() {
  std::lock_guard<std::mutex> lock(append_mutex_);
  if (!file_) {
    return;
  }
  try {
    FlushLocked();
  } catch (...) {
    fclose(std::exchange(file_, nullptr));
    throw;
  }
  if (fclose(std::exchange(file_, nullptr)) != 0) {
    throw std::system_error(errno, std::generic_category(), "KV log close");
  }
}

void KvLogReplay(const std::string &path, KvMap *latest, uint64_t *entry_count) {
  std::vector<char> buffer(kBufferSize);
  std::ifstream input;
  input.rdbuf()->pubsetbuf(buffer.data(), buffer.size());
  input.open(path, std::ios::binary | std::ios::ate);
  if (!input) {
    throw std::runtime_error("cannot open KV log " + path);
  }
  const std::streamoff size = input.tellg();
  input.seekg(0);
  CheckMagic(input);
  uint64_t remaining = size - kMagic.size();
  latest->clear();
  latest->reserve(std::min<uint64_t>(remaining / 1024, 5000000));
  *entry_count = 0;
  while (remaining) {
    uint8_t op;
    uint32_t lengths[2];
    if (
      !input.read(reinterpret_cast<char *>(&op), 1) ||
      !input.read(reinterpret_cast<char *>(lengths), sizeof(lengths))
    ) {
      throw std::runtime_error("truncated KV log record header");
    }
    const uint64_t bytes = kHeaderSize + uint64_t(lengths[0]) + lengths[1];
    if (bytes > remaining || (op != kPut && op != kDelete) || (op == kDelete && lengths[1] != 0)) {
      throw std::runtime_error("invalid KV log record " + std::to_string(*entry_count + 1));
    }
    std::string key(lengths[0], '\0');
    std::string value(lengths[1], '\0');
    if (!input.read(key.data(), key.size()) || !input.read(value.data(), value.size())) {
      throw std::runtime_error("truncated KV log payload");
    }
    if (op == kPut) {
      latest->insert_or_assign(std::move(key), std::move(value));
    } else {
      latest->erase(key);
    }
    ++*entry_count;
    remaining -= bytes;
  }
}

KvLogVerifier::KvLogVerifier(const KvMap &latest) {
  expected_.reserve(latest.size());
  for (const auto &[key, value] : latest) {
    expected_.emplace_back(key, value);
  }
  std::sort(expected_.begin(), expected_.end(), [](const auto &a, const auto &b) {
    return a.first < b.first;
  });
}

void KvLogVerifier::Check(std::string_view key, std::string_view value) {
  if (checked_ == expected_.size() || key < expected_[checked_].first) {
    throw std::runtime_error("extra key " + DisplayKey(key));
  }
  const auto &[expected_key, expected_value] = expected_[checked_];
  if (key != expected_key) {
    throw std::runtime_error("missing key " + DisplayKey(expected_key));
  }
  if (value != expected_value) {
    throw std::runtime_error("value mismatch for key " + DisplayKey(key));
  }
  ++checked_;
}

void KvLogVerifier::CheckRange(
  std::string_view start_key, int requested_len, const std::vector<std::string> &keys,
  const std::vector<std::string> &values
) const {
  if (requested_len < 0) {
    throw std::runtime_error("negative scan length");
  }
  if (keys.size() != values.size()) {
    throw std::runtime_error("scan key/value count mismatch");
  }
  const auto it = std::lower_bound(
    expected_.begin(), expected_.end(), start_key, [](const auto &row, std::string_view key) {
      return row.first < key;
    }
  );
  const size_t expected_count =
    std::min(static_cast<size_t>(requested_len), static_cast<size_t>(expected_.end() - it));
  for (size_t i = 0; i < std::min(keys.size(), expected_count); ++i) {
    const auto &[key, value] = it[i];
    if (keys[i] != key) {
      throw std::runtime_error(
        "key mismatch at offset " + std::to_string(i) + " expected " + DisplayKey(key) +
        " actual " + DisplayKey(keys[i])
      );
    }
    if (values[i] != value) {
      throw std::runtime_error(
        "value mismatch at offset " + std::to_string(i) + " for key " + DisplayKey(key)
      );
    }
  }
  if (keys.size() != expected_count) {
    throw std::runtime_error(
      "scan count mismatch expected " + std::to_string(expected_count) + " actual " +
      std::to_string(keys.size())
    );
  }
}

size_t KvLogVerifier::Finish() const {
  if (checked_ < expected_.size()) {
    throw std::runtime_error("missing key " + DisplayKey(expected_[checked_].first));
  }
  return checked_;
}

}  // namespace ycsbc
