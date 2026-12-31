// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <optional>

#include "host_defaults.h"

// While one of these exists, no runtime asks the system how much memory it has left. The thread that gives back kept memory opens a few
// small files for that, at any time, and a test that counts open files would find one more now and then.
struct NobodyAsksTheSystem {
  NobodyAsksTheSystem() { quixote::detail::AvailableMemoryForTests() = []() noexcept { return std::optional(uint64_t{1} << 40); }; }
  ~NobodyAsksTheSystem() { quixote::detail::AvailableMemoryForTests() = nullptr; }
};
