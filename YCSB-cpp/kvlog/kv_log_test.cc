#include "kv_log.h"

#include <unistd.h>

#include <array>
#include <cstdlib>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>

namespace {

using namespace ycsbc;

void Require(bool ok, const std::string &message) {
  if (!ok) {
    throw std::runtime_error(message);
  }
}

template <typename Operation>
void ExpectFailure(const std::string &reason, Operation operation) {
  try {
    operation();
  } catch (const std::runtime_error &error) {
    if (std::string(error.what()).find(reason) != std::string::npos) {
      return;
    }
    throw;
  }
  throw std::runtime_error("expected failure: " + reason);
}

void TestLog(const std::string &path) {
  const std::string binary_key("a\0\xff", 3);
  const std::string binary_value("\0\xffz\0", 4);
  KvMap latest;
  uint64_t count = 0;
  {
    KvLogWriter load(path);
    load.Put(binary_key, binary_value);
    load.Put("", "");
    load.Put("removed", "old");
    load.Flush();
    std::ifstream bytes(path, std::ios::binary);
    const auto first =
      "ELSMKV01" + std::string("\1\3\0\0\0\4\0\0\0", 9) + binary_key + binary_value;
    std::string actual(first.size(), '\0');
    Require(bytes.read(actual.data(), actual.size()) && actual == first, "unexpected log format");
    KvLogReplay(path, &latest, &count);
    Require(
      count == 3 && latest.at(binary_key) == binary_value && latest.at("").empty(),
      "binary load or flush"
    );
    load.Close();
  }

  constexpr int workers = 8, iterations = 3000;
  std::array<std::string, 13> rows;
  {
    KvLogWriter run(path);
    run.Delete("removed");
    run.Delete("missing");
    std::vector<std::future<void>> tasks;
    for (int t = 0; t < workers; ++t) {
      tasks.emplace_back(std::async(std::launch::async, [&, t] {
        for (int i = 0; i < iterations; ++i) {
          const size_t index = (i + t) % rows.size();
          const auto key     = std::to_string(index);
          auto lock          = run.LockKey(key);
          auto &row          = rows[index];
          if (i % 23 == 0) {
            row.clear();
            run.Delete(key);
          } else {
            row = std::to_string(t) + "/" + std::to_string(i) + std::string(256, char(t));
            run.Put(key, row);
          }
        }
      }));
    }
    for (auto &task : tasks) {
      task.get();
    }
    run.Close();
  }
  KvMap expected = {{binary_key, binary_value}, {"", ""}};
  for (size_t i = 0; i < rows.size(); ++i) {
    if (!rows[i].empty()) {
      expected.emplace(std::to_string(i), rows[i]);
    }
  }
  KvLogReplay(path, &latest, &count);
  Require(count == 5 + workers * iterations, "wrong record count across reopen");
  Require(latest == expected, "replay differs from simulated DB");
}

void TestCheckRange() {
  const std::string binary("2\0x", 3);
  const KvMap expected = {{"a", "1"}, {"c", binary}, {"d", "3"}};
  const KvLogVerifier verifier(expected);
  verifier.CheckRange("", 2, {"a", "c"}, {"1", binary});
  verifier.CheckRange("b", 2, {"c", "d"}, {binary, "3"});
  verifier.CheckRange("d", 5, {"d"}, {"3"});
  verifier.CheckRange("z", 1, {}, {});
  verifier.CheckRange("a", 0, {}, {});
  ExpectFailure("negative", [&] {
    verifier.CheckRange("", -1, {}, {});
  });
  ExpectFailure("key/value", [&] {
    verifier.CheckRange("a", 1, {"a"}, {});
  });
  ExpectFailure("expected 2 actual 1", [&] {
    verifier.CheckRange("a", 2, {"a"}, {"1"});
  });
  ExpectFailure("expected 0 actual 1", [&] {
    verifier.CheckRange("z", 1, {"d"}, {"3"});
  });
  ExpectFailure("key mismatch at offset 1", [&] {
    verifier.CheckRange("a", 3, {"a", "d"}, {"1", "3"});
  });
  ExpectFailure("value mismatch", [&] {
    verifier.CheckRange("c", 1, {"c"}, {"2"});
  });
}

void TestCompare() {
  const std::string extended("a\0", 2);
  const std::string value("x\0y", 3);
  const KvMap expected = {{extended, value}, {"a", ""}, {"", "first"}};
  KvLogVerifier verifier(expected);
  ExpectFailure("missing key", [&] {
    verifier.Check("a", "");
  });
  verifier.Check("", "first");
  ExpectFailure("extra key", [&] {
    verifier.Check("", "first");
  });
  verifier.Check("a", "");
  ExpectFailure("missing key", [&] {
    verifier.Finish();
  });
  ExpectFailure("value mismatch", [&] {
    verifier.Check(extended, "x");
  });
  verifier.Check(extended, value);
  ExpectFailure("extra key", [&] {
    verifier.Check("z", "");
  });
  Require(verifier.Finish() == expected.size(), "wrong checked count");
  verifier.Restart();
  verifier.Check("", "first");
  verifier.Restart();
  ExpectFailure("value mismatch", [&] {
    verifier.Check("", "overwritten");
  });
  verifier.Check("", "first");
  verifier.Check("a", "");
  verifier.Check(extended, value);
  Require(verifier.Finish() == 3 && verifier.KeyAt(2) == extended, "snapshot rescan");
}

void TestCorruption(const std::string &path) {
  KvMap latest;
  uint64_t count;
  const auto replay = [&] {
    KvLogReplay(path, &latest, &count);
  };
  std::ofstream(path, std::ios::binary) << "BADMAGIC";
  ExpectFailure("header", [&] {
    KvLogWriter writer(path);
  });
  ExpectFailure("header", replay);
  std::ofstream(path, std::ios::binary) << "ELSMKV01" << char(1);
  ExpectFailure("truncated", replay);
  for (auto record :
       {std::string("\1\xff\xff\xff\xff\0\0\0\0", 9), std::string("\2\0\0\0\0\1\0\0\0v", 10),
        std::string("\3\0\0\0\0\0\0\0\0", 9)}) {
    std::ofstream(path, std::ios::binary) << "ELSMKV01" << record;
    ExpectFailure("invalid KV log record", replay);
  }
}

}  // namespace

int main() {
  char dir[] = "kv_log_test.XXXXXX";
  if (!mkdtemp(dir)) {
    return 1;
  }
  const auto path = std::string(dir) + "/kv.log";
  int rc          = 0;
  try {
    TestLog(path);
    TestCompare();
    TestCheckRange();
    TestCorruption(path);
  } catch (const std::exception &error) {
    std::cerr << error.what() << '\n';
    rc = 1;
  }
  if (unlink(path.c_str()) || rmdir(dir)) {
    return 1;
  }
  if (!rc) {
    std::cout << "kv_log_test PASS\n";
  }
  return rc;
}
