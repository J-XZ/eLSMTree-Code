#include "core/basic_db.h"
#include "core/db_factory.h"

#include <cstdlib>

namespace {
class AmbiguousDB final : public ycsbc::BasicDB {
 public:
  Status Insert(const std::string &, const std::string &, std::vector<Field> &) override {
    if (attempted_) {
      std::abort();
    }
    attempted_ = true;
    return kOutcomeUnknown;
  }

 private:
  bool attempted_ = false;
};

const bool registered = ycsbc::DBFactory::RegisterDB("ambiguous", []() -> ycsbc::DB * {
  return new AmbiguousDB;
});
}  // namespace
