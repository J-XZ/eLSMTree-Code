#pragma once

#include "../../../YCSB-cpp/utils/properties.h"
#include "leveldb/status.h"
#include <charconv>
#include <stdexcept>
#include <string_view>

namespace compute_cli {
using ycsbc::utils::Properties;
using ycsbc::utils::Trim;

inline void Require(bool condition, const std::string& message) {
  if (!condition) throw std::runtime_error(message);
}

inline void CheckStatus(const leveldb::Status& status,
                        std::string_view operation,
                        const std::string& key = {}) {
  if (!status.ok()) {
    throw std::runtime_error(std::string(operation) + " " + key + ": " +
                             status.ToString());
  }
}

inline Properties ParseProperties(int argc, char** argv) {
  Properties props;
  for (int i = 1; i < argc; ++i) {
    const std::string_view flag = argv[i];
    Require(flag == "-p" || flag == "-P",
            "unknown option: " + std::string(flag));
    Require(++i < argc, "missing value for " + std::string(flag));
    const std::string arg = argv[i];
    if (flag == "-P") {
      std::ifstream input(arg);
      Require(input.is_open(), "cannot open properties file: " + arg);
      props.Load(input);
      Require(!input.bad(), "cannot read properties file: " + arg);
    } else {
      const size_t split = arg.find('=');
      Require(split != std::string::npos, "-p expects key=value: " + arg);
      props.SetProperty(Trim(arg.substr(0, split)),
                        Trim(arg.substr(split + 1)));
    }
  }
  return props;
}

inline int Number(const Properties& props, const char* key, int fallback) {
  const std::string value = props.GetProperty(key, std::to_string(fallback));
  int result = 0;
  const char* end = value.data() + value.size();
  const auto parsed = std::from_chars(value.data(), end, result);
  Require(parsed.ec == std::errc{} && parsed.ptr == end,
          std::string(key) + " expects an integer: " + value);
  return result;
}

}  // namespace compute_cli
