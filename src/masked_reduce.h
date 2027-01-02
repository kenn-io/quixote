// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include <cstddef>
#include <cstdint>
#include <utility>

namespace quixote::detail {
struct BoundPlan;
// Dense, possibly unaligned inputs. Totals are exact for a batch of up to
// UINT32_MAX values, even when the final SUM must wrap.
int64_t SumInt16(const std::byte*, uint32_t rows) noexcept;
Int128 SumInt64(const std::byte*, uint32_t rows, bool unsigned_values) noexcept;
std::pair<int32_t, int32_t> MinMaxInt32(const std::byte*, uint32_t rows) noexcept;

// Whether a sum or a difference of two 64-bit numbers leaves their type in any row.
bool AnyOverflow(bool subtract, bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept;
// All bits that the magnitudes of the numbers on each side have. A negative one counts as -x - 1.
std::pair<uint64_t, uint64_t> Magnitudes(bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept;

bool SupportsMaskedReduction(const BoundPlan&) noexcept;
struct SelectedSum {
  Int128 sum = 0;
  uint64_t count = 0;
};
// Inputs may alias and be unaligned. Predicates compare signed int64 values.
// The addition within a row wraps modulo 2^64, so AnyOverflow() comes first, and the
// total is exact for up to UINT32_MAX rows. No storage is allocated.
SelectedSum FilterSumInt64(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value, bool less) noexcept;
}
