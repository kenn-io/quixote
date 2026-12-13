// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace quixote::detail {
// Values start at row zero of this invocation. Bitmap offsets are independent.
struct RangeColumn {
  const std::byte* data;
  const uint8_t* validity;
  uint64_t offset;
  unsigned width;
  int64_t lower, upper;
};

uint64_t SelectInt64(const std::byte*, uint64_t count, int64_t value, bool less,
                     std::byte* output, const uint8_t* validity, uint64_t offset);

// Test unsigned (value - lower) <= extent in the physical lane width.
// This also covers signed intervals that cross zero. Width zero denotes
// an empty interval, including a strict bound beyond the physical limits.
struct IntegerRange {
  const std::byte* data;
  const uint8_t* validity;
  uint64_t offset;
  unsigned width;
  uint64_t lower, extent;

  uint64_t Mask(size_t row, unsigned count) const noexcept;
  size_t Refine(std::span<uint32_t> rows) const noexcept;
};

// Emit ascending positions once after combining the leaf masks.
template <class Matches>
uint64_t CompactMasks(uint64_t count, std::byte* output, Matches matches) noexcept {
  uint64_t selected = 0;
  for (uint64_t row = 0; row < count; row += 64) {
    const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - row));
    uint64_t mask = matches(row, n);
    if (mask == UINT64_MAX) {
      for (uint32_t i = 0; i < 64; ++i) {
        const uint32_t index = row + i;
        std::memcpy(output + 4 * (selected + i), &index, 4);
      }
      selected += 64;
      continue;
    }
    while (mask) {
      const uint32_t index = row + std::countr_zero(mask);
      std::memcpy(output + 4 * selected++, &index, 4);
      mask &= mask - 1;
    }
  }
  return selected;
}

// Each bound fits the signed physical width. Bits above count are always zero.
uint64_t RangeMask(const RangeColumn&, uint64_t row, unsigned count) noexcept;
uint64_t SelectRanges(std::span<const RangeColumn>, uint64_t count, std::byte* output) noexcept;

// Compare or look up at most 64 consecutive lanes. Validated dictionary IDs
// index the supplied bitset. UINT32_MAX denotes null and never matches.
uint64_t PairMask(const std::byte*, const std::byte*, unsigned width, unsigned count, bool less) noexcept;
uint64_t DictionaryMask(const std::byte* ids, unsigned count, std::span<const uint32_t> members) noexcept;
uint64_t ValidityMask(const uint8_t*, uint64_t offset, unsigned count) noexcept;

// Multiply four pairs with exact signed 64-bit products when both operands fit
// signed 32 bits. Return false if the caller needs full decimal arithmetic.
bool NarrowProducts(const std::byte* a, unsigned a_width, const std::byte* b, unsigned b_width,
                    bool subtract, int32_t constant, int64_t* products) noexcept;
}
