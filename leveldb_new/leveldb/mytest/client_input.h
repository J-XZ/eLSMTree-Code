#pragma once

#include <fstream>
#include <sstream>
#include <stdexcept>
#include <vector>

namespace my_config {

inline std::vector<int> ParseCpuList(const std::string& list) {
  const bool bracketed =
      list.size() >= 2 && list.front() == '[' && list.back() == ']';
  std::istringstream entries(bracketed ? list.substr(1, list.size() - 2)
                                       : list);
  std::vector<int> cores;
  std::string entry;
  while (std::getline(entries, entry, ',')) {
    size_t end = 0;
    const int first = std::stoi(entry, &end);
    const auto rest = entry.find_first_not_of(" \t\r\n\f\v", end);
    if (rest == std::string::npos) {
      cores.push_back(first);
      continue;
    }
    if (entry[rest] != '-' || first < 0) {
      throw std::invalid_argument("invalid CPU core: " + entry);
    }
    const auto last_text = entry.substr(rest + 1);
    const int last = std::stoi(last_text, &end);
    if (last < first ||
        last_text.find_first_not_of(" \t\r\n\f\v", end) != std::string::npos) {
      throw std::invalid_argument("invalid CPU range: " + entry);
    }
    for (int cpu = first; cpu < last; ++cpu) cores.push_back(cpu);
    cores.push_back(last);
  }
  return cores;
}

inline bool ReadKeySample(const std::string& path,
                          std::vector<std::string>& keys) {
  std::ifstream in(path);
  if (!in) {
    return false;
  }
  keys.clear();
  std::string line;
  while (std::getline(in, line)) {
    if (line.empty() || line[0] == '#') {
      continue;
    }
    while (!line.empty() &&
           (line.back() == '\r' || line.back() == ' ' || line.back() == '\t')) {
      line.pop_back();
    }
    if (line.empty() || line[0] == '#') {
      continue;
    }
    keys.push_back(std::move(line));
  }
  return !in.bad();
}

}  // namespace my_config
