// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include <cstddef>
#include <cstdint>
#include <utility>

namespace quixote::detail {
struct BoundPlan;
struct Accumulator;
// Dense, possibly unaligned inputs. Totals are exact for a batch of up to
// UINT32_MAX values, even when the final SUM must wrap.
int64_t SumInt16(const std::byte*, uint32_t rows) noexcept;
Int128 SumInt64(const std::byte*, uint32_t rows, bool unsigned_values) noexcept;
std::pair<int32_t, int32_t> MinMaxInt32(const std::byte*, uint32_t rows) noexcept;

bool SupportsMaskedReduction(const BoundPlan&) noexcept;
// Inputs may alias and be unaligned. Predicates compare signed int64 values;
// payload addition and reduction wrap modulo 2^64. No storage is allocated.
Accumulator FilterSumInt64(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value, bool less) noexcept;
}
