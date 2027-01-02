// SPDX-License-Identifier: MIT
// The kernels that look for an integer overflow in many rows at once, against the same question for one row.
#include "check.h"
#include "kernels.h"
#include "masked_projection.h"
#include "masked_reduce.h"
#include "quixote/error.h"
#include <array>
#include <cstring>
#include <iostream>
#include <limits>
#include <random>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
const std::array<int64_t, 12> kEdges{0, 1, -1, 2, -2, INT64_MAX, INT64_MIN, INT64_MAX - 1, INT64_MIN + 1, INT64_MAX / 2, INT64_MIN / 2, 42};

bool Leaves(bool subtract, bool is_unsigned, int64_t a, int64_t b) {
  int64_t with_sign;
  uint64_t without;
  const auto x = static_cast<uint64_t>(a), y = static_cast<uint64_t>(b);
  if (is_unsigned) return subtract ? __builtin_sub_overflow(x, y, &without) : __builtin_add_overflow(x, y, &without);
  return subtract ? __builtin_sub_overflow(a, b, &with_sign) : __builtin_add_overflow(a, b, &with_sign);
}

// Numbers at an address that no type of 8 bytes would have.
struct Unaligned {
  explicit Unaligned(const std::vector<int64_t>& values) : bytes(values.size() * 8 + 1) {
    if (!values.empty()) std::memcpy(bytes.data() + 1, values.data(), values.size() * 8);
  }
  const std::byte* data() const { return bytes.data() + 1; }
  std::vector<std::byte> bytes;
};

// One pair of numbers in each place among others that fit, for every length up to more than two of the longest vectors.
void EveryPlace() {
  for (const bool is_unsigned : {false, true}) {
    for (const auto a : kEdges) {
      for (const auto b : kEdges) {
        for (size_t rows = 1; rows <= 11; ++rows) {
          for (size_t place = 0; place < rows; ++place) {
            std::vector<int64_t> left(rows, 5), right(rows, 3);
            left[place] = a;
            right[place] = b;
            const Unaligned x(left), y(right);
            for (const bool subtract : {false, true})
              CHECK(AnyOverflow(subtract, is_unsigned, x.data(), y.data(), rows) == Leaves(subtract, is_unsigned, a, b));
            const auto bits = [&](int64_t v) { return static_cast<uint64_t>(is_unsigned || v >= 0 ? v : -(v + 1)); };
            const std::pair<uint64_t, uint64_t> want{bits(a) | (rows > 1 ? 5 : 0), bits(b) | (rows > 1 ? 3 : 0)};
            CHECK(Magnitudes(is_unsigned, x.data(), y.data(), rows) == want);
          }
        }
      }
    }
  }
  CHECK(!AnyOverflow(false, false, nullptr, nullptr, 0));
}

// Only the rows of the masks count.
void MaskedRows() {
  auto side = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false});
  BoundExpr sum{Op::Add, Type::Int64, false};
  sum.left = side;
  sum.right = side;
  sum.can_overflow = true;
  std::mt19937_64 random(7);
  for (const size_t rows : {1, 63, 64, 65, 200}) {
    for (int round = 0; round < 50; ++round) {
      std::vector<int64_t> left(rows, 1), right(rows, 1);
      std::vector<uint64_t> masks((rows + 63) / 64);
      const auto place = random() % rows;
      left[place] = INT64_MAX;
      for (size_t row = 0; row < rows; ++row) masks[row / 64] |= (random() % 2) << (row % 64);
      const Unaligned x(left), y(right);
      bool failed = false;
      try {
        CheckMaskedSums(sum, x.data(), y.data(), rows, masks.data());
      } catch (const EngineError& error) {
        failed = error.code() == ErrorCode::Invalid;
      }
      CHECK(failed == (masks[place / 64] >> (place % 64) & 1));
    }
  }
}
}  // namespace

int main() try {
  EveryPlace();
  MaskedRows();
  return 0;
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
