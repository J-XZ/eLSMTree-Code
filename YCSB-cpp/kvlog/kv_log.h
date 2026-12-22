#pragma once

#include <array>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace ycsbc {

class KvLogWriter {
 public:
  explicit KvLogWriter(const std::string &path);
  ~KvLogWriter();

  std::unique_lock<std::mutex> LockKey(std::string_view key);
  void Put(std::string_view key, std::string_view value);
  void Delete(std::string_view key);
  void Flush();
  void Close();

 private:
  void Append(uint8_t op, std::string_view key, std::string_view value);
  void FlushLocked();

  std::array<std::mutex, 4096> stripes_;
  std::mutex append_mutex_;
  std::vector<char> buffer_;
  std::FILE *file_ = nullptr;
};

using KvMap = std::unordered_map<std::string, std::string>;

void KvLogReplay(const std::string &path, KvMap *latest, uint64_t *entry_count);

class KvLogVerifier {
 public:
  explicit KvLogVerifier(const KvMap &latest);

  void Restart() { checked_ = 0; }

  std::string_view KeyAt(size_t index) const { return expected_.at(index).first; }

  void Check(std::string_view key, std::string_view value);
  void CheckRange(
    std::string_view start_key, int requested_len, const std::vector<std::string> &keys,
    const std::vector<std::string> &values
  ) const;
  size_t Finish() const;

 private:
  std::vector<std::pair<std::string_view, std::string_view>> expected_;
  size_t checked_ = 0;
};

}  // namespace ycsbc
