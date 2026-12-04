// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>

#include "quixote/batch.h"

namespace quixote::detail {
// Ticks of a Timestamp or time-of-day type per second.
constexpr int64_t TicksPerSecond(TimeUnit unit) {
  switch (unit) {
    case TimeUnit::Second: return 1;
    case TimeUnit::Milli: return 1000;
    case TimeUnit::Micro: return 1000000;
    case TimeUnit::Nano: return 1000000000;
  }
  return 1000000;
}

// Converts a tick count between units: exact when finer, floored when coarser.
// Returns false if the result does not fit in int64.
inline bool ConvertTicks(int64_t value, TimeUnit from, TimeUnit to, int64_t& result) {
  const int64_t f = TicksPerSecond(from), t = TicksPerSecond(to);
  if (t >= f) return !__builtin_mul_overflow(value, t / f, &result);
  const int64_t divisor = f / t;
  result = value / divisor - (value % divisor < 0);
  return true;
}
}  // namespace quixote::detail
