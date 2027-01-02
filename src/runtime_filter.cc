// SPDX-License-Identifier: MIT
#include "runtime_filter.h"
#include "batch.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#if defined(__aarch64__)
#include <arm_neon.h>
#endif
#include "quixote/batch.h"

namespace quixote::detail {
namespace {
// Calls f with a value of the C++ type of these lanes.
template <class F>
auto WithLane(KeyLanes lanes, const F& f) {
  switch (lanes.width) {
    case 1: return lanes.has_sign ? f(int8_t{}) : f(uint8_t{});
    case 2: return lanes.has_sign ? f(int16_t{}) : f(uint16_t{});
    case 4: return lanes.has_sign ? f(int32_t{}) : f(uint32_t{});
    default: return f(int64_t{});
  }
}
}  // namespace

std::optional<KeyLanes> KeyLanes::Of(const Type& type) {
  if (const int bits = type.integer_bits()) return KeyLanes{static_cast<uint8_t>(bits / 8), !type.is_unsigned_integer() || bits == 64};
  if (type.id() == TypeId::Decimal128 && type.precision() <= 18) return KeyLanes{8, true, 8};
  if (type == Type::Date32 || type.id() == TypeId::kTime32) return KeyLanes{4, true};
  if (type == Type::Date64() || type.has_unit()) return KeyLanes{8, true};
  return {};
}

KeyLanes KeyLanes::In(const Column& column) const { return column.value_width ? KeyLanes{column.value_width, true} : *this; }

int64_t KeyLanes::Load(const std::byte* value) const {
  return WithLane(*this, [&]<class T>(T lane) -> int64_t {
    std::memcpy(&lane, value, sizeof(lane));
    return lane;
  });
}

RuntimeFilter::RuntimeFilter(int64_t lo, int64_t hi, size_t rows, size_t max_bytes,
    std::pmr::memory_resource* resource, bool prefer_exact, bool defer_zero)
    : RuntimeFilter(lo, hi, rows, max_bytes, resource, prefer_exact, defer_zero, {}) {}

RuntimeFilter::RuntimeFilter(std::span<const int64_t> sample, size_t rows, size_t max_bytes,
    std::pmr::memory_resource* resource)
    : RuntimeFilter(INT64_MIN, INT64_MAX, rows, max_bytes, resource, false, false, sample) {}

uint64_t RuntimeFilter::Capacity(size_t rows, int64_t low, int64_t high, bool prefer_exact, size_t filters, uint64_t limit) {
  const auto useful = std::max<uint64_t>(1 << 20, std::bit_ceil(uint64_t(rows) * 16));
  const auto exact = std::min(ExactShare(limit), useful) / filters, words = ExactWords(low, high);
  if ((prefer_exact || WorthExact(words, rows)) && words <= exact / 8) return exact;
  return std::min(limit / 64, useful) / filters;
}

void RuntimeFilter::AllocateWords(size_t count, bool defer_zero) {
  if (!count) return;
  words_ = static_cast<uint64_t*>(resource_->allocate(count * sizeof(uint64_t), alignof(uint64_t)));
  word_count_ = count;
  index_mask_ = std::bit_ceil(uint64_t(count)) - 1;
  if (!defer_zero) std::memset(words_, 0, count * sizeof(uint64_t));
}

RuntimeFilter::RuntimeFilter(int64_t lo, int64_t hi, size_t rows, size_t max_bytes,
    std::pmr::memory_resource* resource, bool prefer_exact, bool defer_zero, std::span<const int64_t> sample)
    : low(lo), high(hi), resource_(resource), pruning_keys_(resource) {
  const auto cap = std::bit_floor(max_bytes / sizeof(uint64_t));
  if (empty() || !cap) return;
  const uint64_t distance = uint64_t(high) - uint64_t(low);
  const uint64_t required = ExactWords(low, high);
  dense_ = required <= max_bytes / sizeof(uint64_t) && (prefer_exact || WorthExact(required, rows));
  // Fold up to four segments of the estimated range onto one map. A scan
  // over ordered keys can walk a larger map with sequential word accesses.
  const auto span = sample.empty() ? distance : uint64_t(sample.back()) - uint64_t(sample.front());
  auto folded_words = std::bit_ceil(span / 256 + 1);
  const auto folded_cap = sample.empty() ? std::min<size_t>(cap, 1 << 17) : cap;
  folded_ = !dense_ && folded_words <= std::min(folded_cap, rows);
  // What a sample is for writes the rows that pass to disk. So it takes all the room that keeps the segments apart.
  if (folded_ && !sample.empty())
    while (folded_words <= span / 64 && 2 * folded_words <= folded_cap) folded_words *= 2;
  if (folded_) {
    AllocateWords(size_t(folded_words), defer_zero);
    if (!sample.empty()) fold_shift_ = std::countr_zero(folded_words) + 6;
    return;
  }
  // Aim for sixteen bits per input row in the hashed representation.
  AllocateWords(dense_ ? size_t(required) : std::bit_ceil(std::min(cap, rows / 4 + 1)), defer_zero);
}

namespace {
struct Location { size_t word; uint64_t bits; };
Location Locate(const RuntimeFilter& f, int64_t key) {
  uint64_t x = uint64_t(key) - uint64_t(f.low);
  if (f.bitmap()) {
    const auto word = static_cast<size_t>((x >> 6) & f.index_mask());
    if (f.fold_shift()) x ^= (x >> f.fold_shift()) * RuntimeFilter::kFoldStride;
    return {word, UINT64_C(1) << (x & 63)};
  }
  x = uint32_t(x ^ (x >> 32)) * UINT64_C(0x9e3779b1);
  x ^= x >> 31;
  return {static_cast<size_t>((x >> 12) & f.index_mask()),
          (UINT64_C(1) << (x & 63)) | (UINT64_C(1) << ((x >> 6) & 63))};
}
}

void RuntimeFilter::ClearRange(size_t begin, size_t end) {
  if (begin < end && end <= word_count_)
    std::memset(words_ + begin, 0, (end - begin) * sizeof(uint64_t));
}

void RuntimeFilter::Insert(int64_t key) {
  if (!word_count_ || (dense_ && (key < low || key > high))) return;
  const auto [word, bits] = Locate(*this, key);
  distinct_ += dense_ && !(words_[word] & bits);
  words_[word] |= bits;
}

uint64_t RuntimeFilter::InsertRangeAtomic(std::span<const int64_t> keys) {
  if (!word_count_) return 0;
  if (dense_) {
    // Clustered keys often set several bits in one word. Count only bits
    // that this writer added, even if another task overlaps the same run.
    const auto last = uint64_t(high) - uint64_t(low);
    uint64_t added = 0;
    size_t i = 0;
    while (i < keys.size()) {
      const auto delta = uint64_t(keys[i++]) - uint64_t(low);
      if (delta > last) continue;
      const auto word = delta >> 6;
      uint64_t bits = UINT64_C(1) << (delta & 63);
      while (i < keys.size()) {
        const auto next = uint64_t(keys[i]) - uint64_t(low);
        if ((next >> 6) != word || next > last) break;
        bits |= UINT64_C(1) << (next & 63);
        ++i;
      }
      std::atomic_ref<uint64_t> slot(words_[word]);
      if ((slot.load(std::memory_order_relaxed) & bits) == bits) continue;
      const auto prev = slot.fetch_or(bits, std::memory_order_relaxed);
      added += std::popcount(bits & ~prev);
    }
    return added;
  }
  for (int64_t key : keys) {
    const auto [word, bits] = Locate(*this, key);
    std::atomic_ref<uint64_t> slot(words_[word]);
    if ((slot.load(std::memory_order_relaxed) & bits) == bits) continue;
    slot.fetch_or(bits, std::memory_order_relaxed);
  }
  return 0;
}

bool RuntimeFilter::Contains(int64_t key) const {
  if (key < low || key > high) return false;
  if (!word_count_) return true;
  const auto [word, bits] = Locate(*this, key);
  return (words_[word] & bits) == bits;
}

void RuntimeFilter::SetPruningKeys(std::span<const int64_t> complete_keys) {
  // For small builds, file and page bounds can also prune gaps inside [low, high].
  // Bound the extra index to 512 bytes. Contiguous domains only need the endpoints.
  if (complete_keys.size() < 2 || complete_keys.size() > kMaxPruningKeys ||
      uint64_t(high) - uint64_t(low) <= 1) return;
  pruning_keys_.assign(complete_keys.begin(), complete_keys.end());
  std::ranges::sort(pruning_keys_);
  pruning_keys_.erase(std::unique(pruning_keys_.begin(), pruning_keys_.end()), pruning_keys_.end());
}

bool RuntimeFilter::MayMatchRange(int64_t first, int64_t last) const {
  if (last < low || first > high) return false;
  if (pruning_keys_.empty()) return true;
  const auto key = std::ranges::lower_bound(pruning_keys_, first);
  return key != pruning_keys_.end() && *key <= last;
}

bool RuntimeFilter::covers(int64_t first, int64_t last) const {
  return first >= low && last <= high && !empty() &&
      (!word_count_ || (dense_ && distinct_ - 1 == uint64_t(high) - uint64_t(low)));
}

uint64_t RuntimeMaskScalar(const RuntimeFilter& f, const std::byte* p, unsigned width, unsigned count) {
  uint64_t result = 0;
  for (unsigned i = 0; i < count; ++i, p += width) {
    int64_t value;
    if (width == 8) std::memcpy(&value, p, 8);
    else { int32_t v; std::memcpy(&v, p, 4); value = v; }
    result |= uint64_t(f.Contains(value)) << i;
  }
  return result;
}

uint64_t RuntimeFilter::Mask(const std::byte* p, KeyLanes lanes, unsigned count) const {
  if (!lanes.gap && (lanes.width == 8 || (lanes.width == 4 && lanes.has_sign))) return Mask(p, unsigned{lanes.width}, count);
  std::array<int64_t, 64> keys;
  WithLane(lanes, [&]<class T>(T lane) {
    for (unsigned i = 0; i < count; ++i) {
      std::memcpy(&lane, p + i * lanes.step(), sizeof(lane));
      keys[i] = lane;
    }
  });
  return Mask(reinterpret_cast<const std::byte*>(keys.data()), sizeof(int64_t), count);
}

uint64_t RuntimeFilter::Mask(const std::byte* p, unsigned width, unsigned count) const {
  if (empty()) return 0;
#if defined(QUIXOTE_HAS_RUNTIME_FILTER_AVX2)
  if (__builtin_cpu_supports("avx2")) return RuntimeMaskAvx2(*this, p, width, count);
#elif defined(__aarch64__)
  const auto extent = vdupq_n_u64(index_mask_ * 64 + 63);
  unsigned i = 0;
  uint64_t result = 0;
  for (; i + 2 <= count; i += 2, p += 2 * width) {
    const auto key = width == 8 ? vreinterpretq_s64_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(p))) :
        vmovl_s32(vreinterpret_s32_u8(vld1_u8(reinterpret_cast<const uint8_t*>(p))));
    auto x = vreinterpretq_u64_s64(vsubq_s64(key, vdupq_n_s64(low)));
    uint64x2_t match;
    if (bitmap()) {
      const auto within = vcleq_u64(x, vdupq_n_u64(uint64_t(high) - uint64_t(low)));
      const auto idx = vshrq_n_u64(vandq_u64(vandq_u64(x, extent), within), 6);
      const uint64x2_t words{words_[vgetq_lane_u64(idx, 0)], words_[vgetq_lane_u64(idx, 1)]};
      if (fold_shift_) {
        const auto segment = vshlq_u64(x, vdupq_n_s64(-int64_t(fold_shift_)));
        x = veorq_u64(x, vmull_n_u32(vmovn_u64(segment), kFoldStride));
      }
      const auto shift = vbicq_u64(vdupq_n_u64(63), x);
      match = vandq_u64(within, vshlq_u64(words, vreinterpretq_s64_u64(shift)));
    } else {
      match = vandq_u64(vcgeq_s64(key, vdupq_n_s64(low)), vcleq_s64(key, vdupq_n_s64(high)));
      if (word_count_) {
        x = vmull_n_u32(vmovn_u64(veorq_u64(x, vshrq_n_u64(x, 32))), 0x9e3779b1u);
        x = veorq_u64(x, vshrq_n_u64(x, 31));
        const auto idx = vandq_u64(vshrq_n_u64(x, 12), vdupq_n_u64(index_mask_));
        const uint64x2_t words{words_[vgetq_lane_u64(idx, 0)], words_[vgetq_lane_u64(idx, 1)]};
        auto bit = [](uint64x2_t v) {
          return vshlq_u64(vdupq_n_u64(1), vreinterpretq_s64_u64(vandq_u64(v, vdupq_n_u64(63))));
        };
        const auto bits = vorrq_u64(bit(x), bit(vshrq_n_u64(x, 6)));
        match = vandq_u64(match, vceqq_u64(vandq_u64(words, bits), bits));
      }
    }
    result |= ((vgetq_lane_u64(match, 0) >> 63) | ((vgetq_lane_u64(match, 1) >> 63) << 1)) << i;
  }
  return i == count ? result : result | (RuntimeMaskScalar(*this, p, width, count - i) << i);
#endif
  return RuntimeMaskScalar(*this, p, width, count);
}
}  // namespace quixote::detail
