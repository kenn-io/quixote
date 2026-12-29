// SPDX-License-Identifier: MIT
#include "simd_filter.h"
#include <algorithm>
#include <bit>
#include <cstring>
#if defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
#include <arm_neon.h>
#endif

namespace quixote::detail {
#if defined(QUIXOTE_HAS_RANGE_AVX2)
uint64_t IntegerMaskAvx2(const IntegerRange&, size_t) noexcept;
uint64_t RangeMaskAvx2(const RangeColumn&, const std::byte*, unsigned) noexcept;
#endif

namespace {
template <class Fn>
auto VisitRange(const IntegerRange& range, Fn fn) {
  auto visit = [&]<class T>() {
    const auto lower = static_cast<T>(range.lower), extent = static_cast<T>(range.extent);
    return fn([&](size_t i) {
      T value;
      std::memcpy(&value, range.data + i * sizeof(T), sizeof(T));
      return static_cast<T>(value - lower) <= extent;
    });
  };
  switch (range.width) {
    case 1: return visit.template operator()<uint8_t>();
    case 2: return visit.template operator()<uint16_t>();
    case 4: return visit.template operator()<uint32_t>();
    default: return visit.template operator()<uint64_t>();
  }
}
}

uint64_t IntegerRange::Mask(size_t row, unsigned count) const noexcept {
  if (!width) return 0;
  uint64_t mask;
#if defined(QUIXOTE_HAS_RANGE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (count == 64 && __builtin_cpu_supports("avx2")) mask = IntegerMaskAvx2(*this, row);
  else
#endif
    mask = VisitRange(*this, [&](auto matches) {
      uint64_t word = 0;
      for (unsigned i = 0; i < count; ++i) word |= uint64_t(matches(row + i)) << i;
      return word;
    });
  return validity ? mask & ValidityMask(validity, offset + row, count) : mask;
}

size_t IntegerRange::Refine(std::span<uint32_t> rows) const noexcept {
  if (!width) return 0;
  return VisitRange(*this, [&](auto matches) {
    size_t selected = 0;
    for (auto row : rows) {
      rows[selected] = row;
      const auto bit = offset + row;
      selected += (!validity || ((validity[bit / 8] >> (bit % 8)) & 1)) && matches(row);
    }
    return selected;
  });
}

uint64_t RangeMask(const RangeColumn& col, uint64_t row, unsigned count) noexcept {
  if (!count) return 0;
  const auto* data = col.data + row * col.width;
  unsigned i = 0;
  uint64_t mask = 0;
#if defined(QUIXOTE_HAS_RANGE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) {
    mask = RangeMaskAvx2(col, data, count);
    const unsigned lanes = 32 / col.width;
    i = count - count % lanes;
  }
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (col.width == 4) {
    const uint32x4_t weights{1, 2, 4, 8};
    for (; i + 4 <= count; i += 4) {
      int32x4_t v;
      std::memcpy(&v, data + i * 4, 16);
      const auto inside = vandq_u32(vcgeq_s32(v, vdupq_n_s32(col.lower)),
                                    vcleq_s32(v, vdupq_n_s32(col.upper)));
      mask |= uint64_t(vaddvq_u32(vandq_u32(inside, weights))) << i;
    }
  } else {
    const uint64x2_t weights{1, 2};
    for (; i + 2 <= count; i += 2) {
      int64x2_t v;
      std::memcpy(&v, data + i * 8, 16);
      const auto inside = vandq_u64(vcgeq_s64(v, vdupq_n_s64(col.lower)),
                                    vcleq_s64(v, vdupq_n_s64(col.upper)));
      mask |= vaddvq_u64(vandq_u64(inside, weights)) << i;
    }
  }
#endif
  for (; i < count; ++i) {
    int64_t value;
    if (col.width == 4) {
      int32_t v;
      std::memcpy(&v, data + i * 4, 4);
      value = v;
    } else std::memcpy(&value, data + i * 8, 8);
    mask |= uint64_t(value >= col.lower && value <= col.upper) << i;
  }
  return col.validity ? mask & ValidityMask(col.validity, col.offset + row, count) : mask;
}

uint64_t ValidityMask(const uint8_t* validity, uint64_t bit, unsigned count) noexcept {
  uint64_t mask = 0;
  unsigned shift = bit % 8;
  unsigned bytes = (shift + count + 7) / 8;
  std::memcpy(&mask, validity + bit / 8, std::min(bytes, 8u));
  mask >>= shift;
  if (bytes == 9) mask |= uint64_t(validity[bit/8 + 8]) << (64 - shift);
  return mask;
}

#if defined(QUIXOTE_HAS_RANGE_AVX2)
uint64_t PairMaskAvx2(const std::byte*, const std::byte*, unsigned, unsigned, bool) noexcept;
uint64_t DictionaryMaskAvx2(const std::byte*, unsigned, std::span<const uint32_t>) noexcept;
#endif

uint64_t PairMask(const std::byte* a, const std::byte* b, unsigned width, unsigned n, bool less) noexcept {
  uint64_t mask = 0;
  unsigned i = 0;
#if defined(QUIXOTE_HAS_RANGE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) {
    mask = PairMaskAvx2(a, b, width, n, less);
    i = n - n % (32 / width);
  }
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (width == 4) {
    const uint32x4_t weights{1, 2, 4, 8};
    for (; i + 4 <= n; i += 4) {
      int32x4_t x, y;
      std::memcpy(&x, a + 4*i, 16);
      std::memcpy(&y, b + 4*i, 16);
      auto bits = less ? vcltq_s32(x,y) : vceqq_s32(x,y);
      mask |= uint64_t(vaddvq_u32(vandq_u32(bits, weights))) << i;
    }
  } else {
    const uint64x2_t weights{1, 2};
    for (; i + 2 <= n; i += 2) {
      int64x2_t x, y;
      std::memcpy(&x, a + 8*i, 16);
      std::memcpy(&y, b + 8*i, 16);
      auto bits = less ? vcltq_s64(x,y) : vceqq_s64(x,y);
      mask |= vaddvq_u64(vandq_u64(bits, weights)) << i;
    }
  }
#endif
  auto tail = [&]<class T>() {
    for (; i < n; ++i) {
      T x, y;
      std::memcpy(&x, a + width*i, width);
      std::memcpy(&y, b + width*i, width);
      mask |= uint64_t(less ? x < y : x == y) << i;
    }
  };
  if (width == 4) tail.operator()<int32_t>();
  else tail.operator()<int64_t>();
  return mask;
}

uint64_t DictionaryMask(const std::byte* ids, unsigned n, std::span<const uint32_t> members) noexcept {
  unsigned i = 0;
  uint64_t mask = 0;
#if defined(QUIXOTE_HAS_RANGE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) {
    mask = DictionaryMaskAvx2(ids, n, members);
    i = n - n % 8;
  }
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  const uint32x4_t weights{1, 2, 4, 8};
  for (; i + 4 <= n; i += 4) {
    int32x4_t indices;
    std::memcpy(&indices, ids + i*4, 16);
    auto words = vdupq_n_u32(members.front());
    if (members.size() > 1) {
      auto word = [&](uint32_t id) { return id == UINT32_MAX ? 0u : members[id >> 5]; };
      words = uint32x4_t{word(indices[0]), word(indices[1]), word(indices[2]), word(indices[3])};
      indices = vandq_s32(indices, vdupq_n_s32(31));
    }
    const auto flags = vshlq_u32(vdupq_n_u32(1), indices);
    auto bits = vtstq_u32(flags, words);
    mask |= uint64_t(vaddvq_u32(vandq_u32(bits, weights))) << i;
  }
#endif
  for (; i < n; ++i) {
    uint32_t id;
    std::memcpy(&id, ids + 4*i, 4);
    if (id != UINT32_MAX) mask |= uint64_t((members[id >> 5] >> (id & 31)) & 1) << i;
  }
  return mask;
}

uint64_t SelectRanges(std::span<const RangeColumn> columns, uint64_t count,
                      std::byte* output) noexcept {
  return CompactMasks(count, output, [&](uint64_t row, unsigned n) {
    uint64_t mask = RangeMask(columns.front(), row, n);
    for (size_t c = 1; c < columns.size() && mask; ++c) mask &= RangeMask(columns[c], row, n);
    return mask;
  });
}

#if defined(QUIXOTE_HAS_RANGE_AVX2)
bool NarrowProductsAvx2(const std::byte*, unsigned, const std::byte*, unsigned, bool, int32_t,
                        int64_t*) noexcept;
#endif
bool NarrowProducts(const std::byte* a, unsigned aw, const std::byte* b, unsigned bw,
                    bool subtract, int32_t constant, int64_t* products) noexcept {
#if defined(QUIXOTE_HAS_RANGE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2"))
    return NarrowProductsAvx2(a, aw, b, bw, subtract, constant, products);
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  auto load_neon = [](const std::byte* data, unsigned width, int32x4_t& values) {
    if (width == 4) {
      std::memcpy(&values, data, 16);
      return true;
    }
    int64x2_t lo, hi;
    std::memcpy(&lo, data, 16);
    std::memcpy(&hi, data + 16, 16);
    values = vcombine_s32(vmovn_s64(lo), vmovn_s64(hi));
    const auto fits = vandq_u64(vceqq_s64(lo, vmovl_s32(vget_low_s32(values))),
                                vceqq_s64(hi, vmovl_high_s32(values)));
    return vminvq_u32(vreinterpretq_u32_u64(fits)) == UINT32_MAX;
  };
  int32x4_t x, y;
  if (!load_neon(a, aw, x) || !load_neon(b, bw, y)) return false;
  if (subtract) {
    const auto c = vdupq_n_s32(constant);
    const auto diff = vsubq_s32(c, y);
    const auto overflow = vandq_s32(veorq_s32(c, y), veorq_s32(c, diff));
    if (vminvq_s32(overflow) < 0) return false;
    y = diff;
  }
  vst1q_s64(products, vmull_s32(vget_low_s32(x), vget_low_s32(y)));
  vst1q_s64(products + 2, vmull_high_s32(x, y));
  return true;
#endif
  auto load = [](const std::byte* data, unsigned width) -> int64_t {
    if (width == 4) {
      int32_t value;
      std::memcpy(&value, data, 4);
      return value;
    }
    int64_t value;
    std::memcpy(&value, data, 8);
    return value;
  };
  for (unsigned i = 0; i < 4; ++i) {
    const auto x = load(a + i * aw, aw);
    auto y = load(b + i * bw, bw);
    if (x < INT32_MIN || x > INT32_MAX || y < INT32_MIN || y > INT32_MAX) return false;
    if (subtract) y = int64_t(constant) - y;
    if (y < INT32_MIN || y > INT32_MAX) return false;
    products[i] = x * y;
  }
  return true;
}
}
