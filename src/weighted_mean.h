// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>

namespace quixote::detail {
// The mean of values by lengths of time. The sum of value times length has two doubles, about 106 bits, so a value that never changes comes out
// as it is, and a mean never lies outside of its values. Parts can be added in any order, and nothing is ever subtracted.
class WeightedMean {
 public:
  WeightedMean() = default;
  // A value that holds for `length`, which is more than 0. `factor` is a power of two, see NeedsFactor().
  WeightedMean(double value, Int128 length, double factor = 1) : length_(length) {
    if (!std::isfinite(value)) {
      kinds_ = std::isnan(value) ? kNaN : value > 0 ? kInfinity : kNegativeInfinity;
      return;
    }
    const auto size = std::abs(value);
    kinds_ = size == 0 ? 0 : size < kLeast ? kSmall : kUsual;
    value *= factor;
    const auto [high, low] = Scaled(length);
    const auto product = value * high;
    Set(product, std::fma(value, high, -product) + value * low);
  }

  void Add(const WeightedMean& other) {
    kinds_ |= other.kinds_;
    length_ += other.length_;
    const auto sum = high_ + other.high_, part = sum - high_;
    Set(sum, (high_ - (sum - part)) + (other.high_ - part) + low_ + other.low_);
  }

  bool empty() const { return length_ == 0; }
  // Whether all values are so small that their products lose digits. Then take the values times kFactor, and divide the mean by it.
  bool NeedsFactor() const { return kinds_ == kSmall; }
  static constexpr double kFactor = 0x1p300;

  double Mean() const {
    if (kinds_ & kNaN || (kinds_ & kInfinity && kinds_ & kNegativeInfinity)) return std::numeric_limits<double>::quiet_NaN();
    if (kinds_ & (kInfinity | kNegativeInfinity)) return kinds_ & kInfinity ? std::numeric_limits<double>::infinity() : -std::numeric_limits<double>::infinity();
    // Of half the sum, because a mean near the largest double can be rounded past it on the way.
    const auto [high, low] = Scaled(length_);
    const auto sum = high_ / 2, about = sum / high;
    const auto rest = std::fma(-about, high, sum) - about * low + low_ / 2;
    return 2 * (about + rest / high);
  }

 private:
  struct Length { double high, low; };
  // As two doubles, and so small that no product and no sum of them overflows.
  static Length Scaled(Int128 length) {
    const auto high = static_cast<double>(length);
    return {high * 0x1p-128, static_cast<double>(length - static_cast<Int128>(high)) * 0x1p-128};
  }
  void Set(double sum, double rest) {
    high_ = sum + rest;
    low_ = rest - (high_ - sum);
  }
  static constexpr double kLeast = 0x1p-700;
  enum : uint8_t { kNaN = 1, kInfinity = 2, kNegativeInfinity = 4, kUsual = 8, kSmall = 16 };
  double high_ = 0, low_ = 0;
  Int128 length_ = 0;
  uint8_t kinds_ = 0;
};
}  // namespace quixote::detail
