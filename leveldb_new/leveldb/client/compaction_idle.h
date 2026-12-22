#pragma once

#include <cstdio>
#include <string>

namespace leveldb {

inline bool CompactionIdleSatisfied(const std::string& sample) {
  int scheduled, running, imm, flushing, needs, bg_error;
  double score;
  if (std::sscanf(sample.c_str(),
                  "scheduled=%d running=%d imm=%d flushing=%d score=%lf "
                  "needs=%d bg_error=%d",
                  &scheduled, &running, &imm, &flushing, &score, &needs,
                  &bg_error) != 7) {
    return false;
  }
  constexpr char idle[] = " ordered_edit_inflight=0";
  const auto pos = sample.find(idle);
  if (pos == std::string::npos) return false;
  const auto end = pos + sizeof(idle) - 1;
  return (end == sample.size() || sample[end] == ' ') && scheduled == 0 &&
         running == 0 && imm == 0 && flushing == 0 && needs == 0 &&
         bg_error == 0 && score < 1.0;
}

}  // namespace leveldb
