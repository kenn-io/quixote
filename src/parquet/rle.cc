// SPDX-License-Identifier: MIT
#include "rle.h"
#include "rle_unpack.h"
#if defined(QUIXOTE_HAS_RLE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
#include "rle_avx2.h"
#endif
#include <algorithm>
#include <bit>
#include <cstring>
#include <numeric>
#include <utility>
#if defined(__SSE2__) && !defined(QUIXOTE_MASKS_PORTABLE)
#include <emmintrin.h>
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
#include <arm_neon.h>
#endif
#include "quixote/error.h"

namespace quixote::detail::parquet_scan {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }
static_assert(std::endian::native == std::endian::little);

// Constant offsets and widths let the compiler combine loads and vectorize.
// Every load stays inside its eight-value group, including the final group.
template<unsigned Width, std::size_t Index>
uint32_t UnpackOne(const uint8_t* data) {
  if constexpr (Width == 0) return 0;
  else {
    constexpr unsigned bit = Index * Width;
    uint64_t word = 0;
    std::memcpy(&word, data + bit / 8, (bit % 8 + Width + 7) / 8);
    return (word >> (bit % 8)) & ((uint64_t{1} << Width) - 1);
  }
}
template<unsigned Width, std::size_t Index>
uint32_t UnpackWord(const std::array<uint32_t, Width>& words) {
  if constexpr (Width == 0) return 0;
  else {
    constexpr unsigned bit = Index * Width;
    uint32_t value = words[bit / 32] >> (bit % 32);
    if constexpr (bit % 32 + Width > 32)
      value |= words[bit / 32 + 1] << (32 - bit % 32);
    if constexpr (Width < 32) value &= (uint32_t{1} << Width) - 1;
    return value;
  }
}
template<class T, unsigned Width, std::size_t... I>
void Unpack32(const uint8_t* data, T* out, std::index_sequence<I...>) {
  std::array<uint32_t, Width> words;
  if constexpr (Width) std::memcpy(words.data(), data, sizeof(words));
  ((out[I] = static_cast<T>(UnpackWord<Width, I>(words))), ...);
}
template<class T, unsigned Width, std::size_t... I>
void Unpack(const uint8_t* data, T* out, std::size_t groups, std::index_sequence<I...>) {
  // Two-byte windows are cheap directly; wider windows benefit from sharing
  // 32-bit loads across a full block instead of assembling 3-5 bytes per value.
  if constexpr (Width != 32 && Width + 8 - std::gcd(Width, 8U) > 16) {
    while (groups >= 4) {
      Unpack32<T, Width>(data, out, std::make_index_sequence<32>{});
      data += 4 * Width; out += 32; groups -= 4;
    }
  }
  for (std::size_t group = 0; group < groups; ++group) {
#if defined(__SSE2__) && !defined(QUIXOTE_MASKS_PORTABLE)
    if constexpr (sizeof(T) == 4 && (Width == 8 || Width == 16)) {
      const auto zero = _mm_setzero_si128();
      const auto values = [&] {
        if constexpr (Width == 8)
          return _mm_unpacklo_epi8(_mm_loadl_epi64(reinterpret_cast<const __m128i*>(data)), zero);
        else return _mm_loadu_si128(reinterpret_cast<const __m128i*>(data));
      }();
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out), _mm_unpacklo_epi16(values, zero));
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out + 4), _mm_unpackhi_epi16(values, zero));
    } else
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
    if constexpr (sizeof(T) == 4 && (Width == 4 || Width == 6 || Width == 12)) {
      using Lanes = PackedIndexLanes<Width>;
      const auto bytes = Lanes::template Load<uint8x16_t>(data, groups - group);
      for (unsigned half : {0U, 4U}) {
        const auto words = vreinterpretq_u32_u8(vqtbl1q_u8(bytes, vld1q_u8(Lanes::bytes.data() + 4 * half)));
        const auto shifts = vnegq_s32(vld1q_s32(Lanes::shifts.data() + half));
        const auto indices = vandq_u32(vshlq_u32(words, shifts), vdupq_n_u32((1U << Width) - 1));
        vst1q_u32(out + half, indices);
      }
    } else
    if constexpr (sizeof(T) == 4 && (Width == 8 || Width == 16)) {
      uint16x8_t values;
      if constexpr (Width == 8) {
        uint8x8_t bytes;
        std::memcpy(&bytes, data, sizeof(bytes));
        values = vmovl_u8(bytes);
      } else {
        std::memcpy(&values, data, sizeof(values));
      }
      vst1q_u32(out, vmovl_u16(vget_low_u16(values)));
      vst1q_u32(out + 4, vmovl_u16(vget_high_u16(values)));
    } else
#endif
    {
      ((out[I] = static_cast<T>(UnpackOne<Width, I>(data))), ...);
    }
    data += Width;
    out += 8;
  }
}
template<class T, std::size_t... Width>
constexpr auto Unpackers(std::index_sequence<Width...>) {
  using Function = void (*)(const uint8_t*, T*, std::size_t, std::index_sequence<0,1,2,3,4,5,6,7>);
  return std::array<Function, sizeof...(Width)>{&Unpack<T, Width, 0,1,2,3,4,5,6,7>...};
}
template<class T>
void UnpackGroups(const uint8_t* data, T* out, std::size_t groups, unsigned width) {
#if defined(QUIXOTE_HAS_RLE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if constexpr (std::is_same_v<T, uint32_t>) {
    if (width && width <= kMaxAvx2IndexWidth && __builtin_cpu_supports("avx2")) {
      UnpackIndicesAvx2(data, out, groups, width);
      return;
    }
  }
#endif
  static constexpr auto functions = Unpackers<T>(std::make_index_sequence<33>{});
  functions[width](data, out, groups, std::make_index_sequence<8>{});
}
}

bool DictionaryIdsValid(std::span<const uint32_t> ids, uint32_t size) noexcept {
#if defined(QUIXOTE_HAS_RLE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (ids.size() >= 8 && __builtin_cpu_supports("avx2")) return DictionaryIdsValidAvx2(ids, size);
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (ids.size() >= 4) {
    auto maximum = vdupq_n_u32(0);
    do {
      maximum = vmaxq_u32(maximum, vld1q_u32(ids.data()));
      ids = ids.subspan(4);
    } while (ids.size() >= 4);
    if (vmaxvq_u32(maximum) >= size) return false;
  }
#endif
  return std::ranges::all_of(ids, [size](auto id) { return id < size; });
}

void RleDecoder::Reset(std::span<const uint8_t> data, unsigned width) {
  if (width > 32) Invalid("invalid Parquet bit width");
  input_ = data;
  width_ = width;
  remaining_ = tail_begin_ = tail_end_ = 0;
  packed_ = nullptr;
  short_ = false;
}

// Impala 1.2 rounds the length of the last packed run up to a whole group, but leaves the bytes out that no value needs. The
// run then counts as many values as have all of their bits. So a page that lacks one is still an error.
void RleDecoder::LastOfShortRun() {
  const auto values = static_cast<uint32_t>(input_.size() * 8 / width_);
  if (!values) Invalid("truncated Parquet packed run");
  std::array<uint8_t, 32> group{};  // The unpackers read all bytes of a group, which has up to 32.
  std::ranges::copy(input_, group.begin());
  UnpackGroups(group.data(), tail_.data(), 1, width_);
  tail_begin_ = 0;
  tail_end_ = remaining_ = values;
  input_ = {};
  short_ = false;
}

void RleDecoder::NextRun() {
  if (short_) return LastOfShortRun();
  uint32_t header = 0;
  for (unsigned shift = 0;; shift += 7) {
    if (input_.empty()) Invalid("truncated Parquet RLE header");
    const auto byte = input_.front(); input_ = input_.subspan(1);
    if (shift == 28 && byte > 15) Invalid("invalid Parquet RLE header");
    header |= uint32_t(byte & 127) << shift;
    if (!(byte & 128)) break;
  }
  const auto count = header >> 1;
  if (!count) Invalid("empty Parquet RLE run");
  if (header & 1) {
    if (count > uint32_t(INT32_MAX) / 8) Invalid("Parquet packed run is too long");
    const auto bytes = uint64_t(count) * width_;
    packed_ = input_.data();
    if (bytes > input_.size()) {
      const auto groups = input_.size() / width_;
      input_ = input_.subspan(groups * width_);
      short_ = !input_.empty();
      if (!groups) return LastOfShortRun();
      remaining_ = static_cast<uint32_t>(groups * 8);
      return;
    }
    input_ = input_.subspan(bytes);
    remaining_ = count * 8;
  } else {
    const auto bytes = (width_ + 7) / 8;
    if (bytes > input_.size()) Invalid("truncated Parquet repeated value");
    // A repeated value occupies zero to four bytes. Keep short, unaligned
    // reads in registers without reading into the next run or page.
    uint32_t value = 0;
    switch (bytes) {
      case 1: value = input_[0]; break;
      case 2: std::memcpy(&value, input_.data(), 2); break;
      case 3: std::memcpy(&value, input_.data(), 3); break;
      case 4: std::memcpy(&value, input_.data(), 4); break;
    }
    if (width_ < 32 && (value >> width_)) Invalid("invalid Parquet repeated value");
    repeated_ = value;
    input_ = input_.subspan(bytes);
    packed_ = nullptr;
    remaining_ = count;
  }
}

std::optional<uint32_t> RleDecoder::ReadRepeated(uint32_t count) {
  if (!count) return {};
  if (!remaining_) NextRun();
  if (packed_ || remaining_ < count) return {};
  remaining_ -= count;
  return repeated_;
}

bool RleDecoder::ConsumeRepeated(uint32_t value, uint32_t count) {
  if (!count) return true;
  if (!remaining_) NextRun();
  if (packed_ || repeated_ != value || remaining_ < count) return false;
  remaining_ -= count;
  return true;
}

void RleDecoder::Skip(uint32_t count) {
  while (count) {
    if (!remaining_) NextRun();
    const uint32_t n = std::min(count, remaining_);
    if (packed_) {
      const auto buffered = std::min(n, tail_end_ - tail_begin_);
      tail_begin_ += buffered;
      const auto rest = n - buffered;
      packed_ += (rest / 8) * size_t(width_);
      if (rest % 8) {
        UnpackGroups(packed_, tail_.data(), 1, width_);
        packed_ += width_;
        tail_begin_ = rest % 8;
        tail_end_ = 8;
      }
    }
    remaining_ -= n;
    count -= n;
  }
}

template<class T>
void RleDecoder::Decode(std::span<T> out) {
  if (width_ > sizeof(T) * 8) Invalid("Parquet value exceeds destination width");
  while (!out.empty()) {
    if (!remaining_) NextRun();
    const auto count = std::min<std::size_t>(remaining_, out.size());
    auto target = out.first(count);
    if (!packed_) FillRun(target.data(), target.size(), static_cast<T>(repeated_));
    else {
      while (!target.empty()) {
        if (tail_begin_ < tail_end_) {
          const auto n = std::min<std::size_t>(target.size(), tail_end_ - tail_begin_);
          std::copy_n(tail_.data() + tail_begin_, n, target.data());
          tail_begin_ += n;
          target = target.subspan(n);
        } else if (target.size() >= 8) {
          const auto groups = target.size() / 8;
          UnpackGroups(packed_, target.data(), groups, width_);
          packed_ += groups * width_;
          target = target.subspan(groups * 8);
        } else {
          UnpackGroups(packed_, tail_.data(), 1, width_);
          packed_ += width_;
          tail_begin_ = 0; tail_end_ = 8;
        }
      }
    }
    remaining_ -= count;
    out = out.subspan(count);
  }
}
void RleDecoder::Read(std::span<uint32_t> out) { Decode(out); }
void RleDecoder::Read(std::span<int16_t> out) { Decode(out); }

unsigned DefinitionLevels::BitsOf(int16_t highest) { return std::bit_width(static_cast<unsigned>(highest)); }

void DefinitionLevels::Reset(std::span<const uint8_t> data, int16_t highest) {
  levels_.Reset(data, BitsOf(highest));
  packed_ = {};
  highest_ = highest;
}

void DefinitionLevels::ResetPacked(std::span<const uint8_t> data, int16_t highest) {
  packed_ = data;
  bit_ = 0;
  highest_ = highest;
}

uint32_t DefinitionLevels::Read(std::span<int16_t> out) {
  if (packed_.data()) {
    const auto bits = BitsOf(static_cast<int16_t>(highest_));
    if (out.size() > (packed_.size() * 8 - bit_) / bits) Invalid("truncated Parquet packed levels");
    for (auto& level : out) {
      level = 0;
      for (unsigned i = 0; i < bits; ++i, ++bit_) level = static_cast<int16_t>(level * 2 + ((packed_[bit_ / 8] >> (7 - bit_ % 8)) & 1));
    }
  } else levels_.Read(out);
  uint32_t values = 0;
  if (highest_ == 1) {
    for (const auto level : out) values += level;
    return values;
  }
  const auto highest = static_cast<int16_t>(highest_);
  bool above = false;
  for (auto& level : out) {
    above |= level > highest;
    level = level == highest;
    values += level;
  }
  if (above) Invalid("Parquet level exceeds its schema");
  return values;
}
}  // namespace quixote::detail::parquet_scan
