// SPDX-License-Identifier: MIT
#include "masked_reduce.h"
#include "kernels.h"
#include "check.h"
#include <algorithm>
#include <array>
#include <cstring>
#include "test_platform.h"

using quixote::detail::FilterSumInt64;

class Guarded {
 public:
  explicit Guarded(std::size_t bytes) {
    const auto page = static_cast<std::size_t>(sysconf(_SC_PAGESIZE));
    const auto writable = ((bytes + page - 1) / page + 1) * page;
    extent_ = writable + page;
    base_ = mmap(nullptr, extent_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
    CHECK(base_ != MAP_FAILED);
    auto* end = static_cast<std::byte*>(base_) + writable;
    CHECK(mprotect(end, page, PROT_NONE) == 0);
    data = end - bytes;
  }
  ~Guarded() { munmap(base_, extent_); }
  std::byte* data;
 private:
  void* base_;
  std::size_t extent_;
};

int main() {
  auto empty = FilterSumInt64(nullptr, nullptr, nullptr, 0, 0, true);
  CHECK(empty.sum == 0 && empty.count == 0);
  for (uint64_t rows = 1; rows <= 129; ++rows) {
    for (bool unaligned : {false, true}) {
      Guarded predicate(rows * 8 + 5 * unaligned);
      Guarded left(rows * 8 + unaligned), right(rows * 8 + 3 * unaligned);
      for (uint64_t i = 0; i < rows; ++i) {
        const uint64_t a = i + 1, b = 3 * i + 5;
        const int64_t p = i;
        std::memcpy(predicate.data + i * 8, &p, 8);
        std::memcpy(left.data + i * 8, &a, 8);
        std::memcpy(right.data + i * 8, &b, 8);
      }
      // The arithmetic progression has a closed-form sum, independent of the leaf.
      auto all = FilterSumInt64(predicate.data, left.data, right.data, rows, INT64_MAX, true);
      CHECK(all.sum == 2 * rows * rows + 4 * rows && all.count == rows);
      auto alias = FilterSumInt64(predicate.data, left.data, left.data, rows, INT64_MAX, true);
      CHECK(alias.sum == rows * (rows + 1) && alias.count == rows);
      auto alias_left = FilterSumInt64(predicate.data, predicate.data, right.data, rows, INT64_MAX, true);
      CHECK(alias_left.sum == 2 * rows * rows + 3 * rows && alias_left.count == rows);
      auto alias_right = FilterSumInt64(predicate.data, left.data, predicate.data, rows, INT64_MAX, true);
      CHECK(alias_right.sum == rows * rows && alias_right.count == rows);
      const auto prefix = std::min(rows, uint64_t{64});
      auto partial = FilterSumInt64(predicate.data, left.data, right.data, rows, 64, true);
      CHECK(partial.sum == 2 * prefix * prefix + 4 * prefix && partial.count == prefix);
      auto equal = FilterSumInt64(predicate.data, left.data, right.data, rows, 17, false);
      CHECK(equal.sum == (rows > 17 ? 74 : 0) && equal.count == (rows > 17 ? 1 : 0));
      auto none = FilterSumInt64(predicate.data, left.data, right.data, rows, 0, true);
      CHECK(none.sum == 0 && none.count == 0);
      const auto aliased_rows = std::min(rows, uint64_t{63});
      auto predicate_alias = FilterSumInt64(left.data, left.data, left.data, rows, 64, true);
      CHECK(predicate_alias.sum == aliased_rows * (aliased_rows + 1) && predicate_alias.count == aliased_rows);
      for (uint64_t bit = 0; bit < rows; ++bit) {
        auto one = FilterSumInt64(predicate.data, left.data, right.data, rows, bit, false);
        CHECK(one.sum == 4 * bit + 6 && one.count == 1);
        auto one_left = FilterSumInt64(predicate.data, predicate.data, right.data, rows, bit, false);
        CHECK(one_left.sum == 4 * bit + 5 && one_left.count == 1);
        auto one_right = FilterSumInt64(predicate.data, left.data, predicate.data, rows, bit, false);
        CHECK(one_right.sum == 2 * bit + 1 && one_right.count == 1);
      }
    }
  }
  // Two values that overflow wrap within their row. The total does not.
  const auto limit = quixote::detail::Int128{1} << 63;
  std::array<uint64_t, 64> left{}, right{};
  std::array<int64_t, 64> predicate{};
  const std::array<uint64_t, 4> a{UINT64_MAX, INT64_MAX, 1, uint64_t{1} << 63};
  const std::array<uint64_t, 4> b{1, 1, UINT64_MAX, uint64_t{1} << 63};
  for (std::size_t i = 0; i < 64; ++i) { left[i] = a[i % 4]; right[i] = b[i % 4]; }
  right[63] += 9;
  predicate.fill(-1);
  const auto* p = reinterpret_cast<const std::byte*>(predicate.data());
  const auto* lhs = reinterpret_cast<const std::byte*>(left.data());
  const auto* rhs = reinterpret_cast<const std::byte*>(right.data());
  auto wrapped = FilterSumInt64(p, lhs, rhs, 64, 0, true);
  CHECK(wrapped.sum == 9 - 16 * limit && wrapped.count == 64);
  auto alias_wrapped = FilterSumInt64(p, lhs, lhs, 64, 0, true);
  CHECK(alias_wrapped.sum == -32 && alias_wrapped.count == 64);
  for (std::size_t i = 0; i < 64; ++i)
    predicate[i] = std::array<int64_t, 4>{INT64_MIN, INT64_MAX, 0, -1}[i % 4];
  auto negative = FilterSumInt64(p, lhs, rhs, 64, 0, true);
  CHECK(negative.sum == 9 && negative.count == 32);
  auto negative_alias_left = FilterSumInt64(p, p, rhs, 64, 0, true);
  CHECK(negative_alias_left.sum == 9 - 2 * limit && negative_alias_left.count == 32);
  auto negative_alias_right = FilterSumInt64(p, lhs, p, 64, 0, true);
  CHECK(negative_alias_right.sum == 32 * (limit - 1) && negative_alias_right.count == 32);
  auto maximum = FilterSumInt64(p, lhs, rhs, 64, INT64_MAX, false);
  CHECK(maximum.sum == -16 * limit && maximum.count == 16);
  auto minimum = FilterSumInt64(p, lhs, rhs, 64, INT64_MIN, true);
  CHECK(minimum.sum == 0 && minimum.count == 0);
}
