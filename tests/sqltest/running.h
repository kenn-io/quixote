// SPDX-License-Identifier: MIT
// Which tests run at the moment. A crash or a hang takes the whole program with it, so its last words have to name them.
#pragma once
#include <cstddef>
#include <string>

namespace sqltest {
inline constexpr std::size_t kMostRunning = 256;

// One file that runs, up to its end. The path has to stay where it is.
class Running {
 public:
  explicit Running(const char* path);
  ~Running();
  Running(const Running&) = delete;
  Running& operator=(const Running&) = delete;
  void At(std::size_t line);

 private:
  std::size_t slot_;
};

// The test that has been running for the longest time, or nothing.
std::string LongestRunning();
// From now on, a crash or an interrupt names all tests that have not ended, and then ends the program as it would have done.
void NameRunningAtTheEnd();
// Whether that has begun. Nothing should be written behind it.
bool NamedRunning();
}  // namespace sqltest
