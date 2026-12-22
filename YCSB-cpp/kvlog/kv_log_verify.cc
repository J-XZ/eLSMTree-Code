#include "kv_log.h"
#include "client/elsm_client.h"

#include <charconv>
#include <iostream>
#include <stdexcept>
#include <system_error>

namespace {

using leveldb::ElsMClient;
using ycsbc::KvLogVerifier;

struct Options {
  std::string mode;
  std::string main_addr;
  std::string owner_addr;
  std::string log;
  int slot      = -1;
  int page_size = 4096;
};

int ParseNumber(std::string_view value, int minimum) {
  int number;
  const auto end = value.data() + value.size();
  auto result    = std::from_chars(value.data(), end, number);
  if (result.ec != std::errc{} || result.ptr != end || number < minimum) {
    throw std::invalid_argument("invalid numeric argument " + std::string(value));
  }
  return number;
}

Options Parse(int argc, char **argv) {
  Options options;
  for (int i = 1; i < argc; i += 2) {
    const std::string flag = argv[i];
    if (i + 1 == argc) {
      throw std::invalid_argument("missing value for " + flag);
    }
    const std::string value = argv[i + 1];
    if (flag == "--mode") {
      options.mode = value;
    } else if (flag == "--main-addr") {
      options.main_addr = value;
    } else if (flag == "--owner-addr") {
      options.owner_addr = value;
    } else if (flag == "--kv-log") {
      options.log = value;
    } else if (flag == "--slot") {
      options.slot = ParseNumber(value, 0);
    } else if (flag == "--page-size") {
      options.page_size = ParseNumber(value, 1);
    } else {
      throw std::invalid_argument("unknown argument " + flag);
    }
  }
  const bool primary = options.mode == "verify-primary" && !options.main_addr.empty() &&
                       options.owner_addr.empty() && options.slot == -1;
  const bool replica = options.mode == "verify-replica" && !options.owner_addr.empty() &&
                       options.main_addr.empty() && options.slot >= 0;
  if ((!primary && !replica) || options.log.empty()) {
    throw std::invalid_argument(
      "usage: kv_log_verify --mode verify-primary --main-addr IP:PORT --kv-log PATH [--page-size "
      "N]\n"
      "       kv_log_verify --mode verify-replica --owner-addr IP:PORT --slot S --kv-log PATH "
      "[--page-size N]"
    );
  }
  return options;
}

void RequireOk(const leveldb::Status &status) {
  if (!status.ok()) {
    throw std::runtime_error(status.ToString());
  }
}

void VerifyPrimary(const Options &options, KvLogVerifier &verifier) {
  ElsMClient::Config config;
  config.main_addrs.push_back(options.main_addr);
  ElsMClient db(std::move(config));
  RequireOk(db.Connect());
  std::string start;
  std::vector<std::string> keys, values;
  for (;;) {
    keys.clear();
    values.clear();
    RequireOk(db.Scan({}, start, options.page_size, &keys, &values));
    if (keys.size() != values.size()) {
      throw std::runtime_error("invalid primary Scan page");
    }
    if (keys.empty()) {
      return;
    }
    for (size_t i = 0; i < keys.size(); ++i) {
      verifier.Check(keys[i], values[i]);
    }
    start = keys.back() + '\0';
  }
}

void VerifyReplica(const Options &options, KvLogVerifier &verifier) {
  std::string start, next;
  bool include_start = true;
  ElsMClient::Rows entries;
  for (;;) {
    bool more = false;
    RequireOk(
      ElsMClient::ScanReplicaSlot(
        options.owner_addr, options.slot, start, include_start, options.page_size, &entries, &more,
        &next
      )
    );
    for (const auto &[key, value] : entries) {
      verifier.Check(key, value);
    }
    if (!more) {
      return;
    }
    if (entries.empty() || next != entries.back().first || (!include_start && next <= start)) {
      throw std::runtime_error("invalid replica Scan cursor");
    }
    start         = std::move(next);
    include_start = false;
  }
}

}  // namespace

int main(int argc, char **argv) {
  try {
    const auto options = Parse(argc, argv);
    ycsbc::KvMap latest;
    uint64_t entries;
    ycsbc::KvLogReplay(options.log, &latest, &entries);
    KvLogVerifier verifier(latest);
    const bool primary = options.mode == "verify-primary";
    if (primary) {
      VerifyPrimary(options, verifier);
    } else {
      VerifyReplica(options, verifier);
    }
    const auto checked = verifier.Finish();
    if (primary) {
      std::cout << "KV_LOG_VERIFY_PRIMARY_PASS";
    } else {
      std::cout << "KV_LOG_VERIFY_REPLICA_PASS slot=" << options.slot;
    }
    std::cout << " checked=" << checked << " log_entries=" << entries << '\n';
    return 0;
  } catch (const std::exception &error) {
    std::cerr << "kv_log_verify: " << error.what() << '\n';
    return 1;
  }
}
