#include "core/basic_db.h"
#include "core/db_factory.h"

#include <cstdio>
#include <mutex>
#include <string>
#include <vector>

namespace {
class RecordingDB final : public ycsbc::BasicDB {
 public:
  Status Insert(const std::string &, const std::string &key, std::vector<Field> &values) override {
    if (values.size() != 1) {
      return kError;
    }
    std::lock_guard<std::mutex> lock(mu_);
    std::printf("TRACE_REC p %s %zu\n", key.c_str(), values[0].value.size());
    return kOK;
  }

  Status Read(
    const std::string &, const std::string &key, const std::vector<std::string> *,
    std::vector<Field> &
  ) override {
    std::lock_guard<std::mutex> lock(mu_);
    std::printf("TRACE_REC g %s\n", key.c_str());
    return kOK;
  }

 private:
  static std::mutex mu_;
};

std::mutex RecordingDB::mu_;

const bool registered = ycsbc::DBFactory::RegisterDB("recording", []() -> ycsbc::DB * {
  return new RecordingDB;
});
}  // namespace
