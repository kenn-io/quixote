// SPDX-License-Identifier: MIT
// Independent implementation of parquet-format Encodings.md DELTA_BINARY_PACKED.
// Arrow 9b34c4a6's decoder and wraparound tests are behavior references.
#include "delta.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>
#include "quixote/error.h"

namespace quixote::detail::parquet_scan {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }
uint64_t Unzigzag(uint64_t value) { return (value >> 1) ^ (uint64_t{0} - (value & 1)); }
// The format wraps INT32 deltas in 32 bits. DuckDB 2.0 subtracts in 64 bits
// instead, so a delta, a minimum or a first UINT32 value can need a 33rd bit.
// Values are rebuilt modulo 2^32, which restores what DuckDB was given.
unsigned WireBits(unsigned width) { return width == 32 ? 33 : 64; }
}

uint64_t DeltaDecoder::Varint(unsigned bits) {
  uint64_t value = 0;
  for (unsigned shift = 0; shift < bits; shift += 7) {
    if (input_.empty()) Invalid("truncated Parquet delta varint");
    const auto byte = input_.front(); input_ = input_.subspan(1);
    const auto part = unsigned(byte & 127);
    if (bits - shift < 7 && part >= (1U << (bits - shift)))
      Invalid("overflowed Parquet delta varint");
    value |= uint64_t(part) << shift;
    if (!(byte & 128)) return value;
  }
  Invalid("overflowed Parquet delta varint");
}

std::span<const uint8_t> DeltaDecoder::End() const {
  auto walk = *this;
  for (auto left = remaining_ - first_; left; left -= std::min(left, mini_values_)) walk.NextMiniBlock();
  return walk.input_;
}

void DeltaDecoder::Reset(std::span<const uint8_t> data, unsigned width, uint32_t maximum_values) {
  if (width != 32 && width != 64) Invalid("invalid Parquet delta integer width");
  input_ = data; width_ = width;
  widths_ = {}; packed_ = {};
  remaining_ = mini_remaining_ = mini_count_ = mini_index_ = 0;
  first_ = false;
  // All-null pages may omit the encoded value area. Reading any value still
  // fails the remaining-count check, including malformed required pages.
  if (input_.empty()) return;
  const auto block_values = Varint(32);
  mini_count_ = Varint(32);
  if (!block_values || block_values % 128 || !mini_count_ || block_values % mini_count_)
    Invalid("invalid Parquet delta block geometry");
  mini_values_ = block_values / mini_count_;
  if (!mini_values_ || mini_values_ % 32) Invalid("invalid Parquet delta miniblock size");
  remaining_ = Varint(32);
  if (remaining_ > maximum_values) Invalid("Parquet delta count exceeds page rows");
  last_ = Unzigzag(Varint(WireBits(width_)));
  mini_index_ = mini_count_;
  first_ = remaining_ != 0;
}

void DeltaDecoder::NextMiniBlock() {
  if (mini_index_ == mini_count_) {
    minimum_ = Unzigzag(Varint(WireBits(width_)));
    if (mini_count_ > input_.size()) Invalid("truncated Parquet delta widths");
    widths_ = input_.first(mini_count_); input_ = input_.subspan(mini_count_);
    mini_index_ = 0;
  }
  // Unused widths in the last block may have arbitrary values. Validate only
  // a miniblock actually needed by the declared value count.
  packed_width_ = widths_[mini_index_++];
  if (packed_width_ > WireBits(width_)) Invalid("Parquet delta width exceeds integer width");
  const auto bytes = uint64_t(mini_values_) * packed_width_ / 8;
  if (bytes > input_.size()) Invalid("truncated Parquet delta miniblock");
  packed_ = input_.first(bytes); input_ = input_.subspan(bytes);
  bit_offset_ = 0; mini_remaining_ = mini_values_;
}

uint64_t DeltaDecoder::Unpack(uint64_t bit) const {
  const auto shift = unsigned(bit % 8);
  const auto* data = packed_.data() + bit / 8;
  const auto bytes = (shift + packed_width_ + 7) / 8;
  uint64_t value = 0;
  std::memcpy(&value, data, std::min(bytes, 8U));
  if constexpr (std::endian::native == std::endian::big) value = __builtin_bswap64(value);
  value >>= shift;
  if (bytes > 8) value |= uint64_t(data[8]) << (64 - shift);
  if (packed_width_ < 64) value &= (uint64_t{1} << packed_width_) - 1;
  return value;
}

template<bool Emit, class Word>
void DeltaDecoder::Decode(std::span<Word> out, uint32_t count) {
  using Unsigned = std::make_unsigned_t<Word>;
  if (width_ != sizeof(Word) * 8 || count > remaining_)
    Invalid("invalid Parquet delta read count or width");
  auto* target = out.data();
  if (count && first_) {
    if constexpr (Emit) *target++ = std::bit_cast<Word>(static_cast<Unsigned>(last_));
    first_ = false; --count; --remaining_;
  }
  while (count) {
    if (!mini_remaining_) NextMiniBlock();
    const auto n = std::min(count, mini_remaining_);
    Unsigned last = last_, minimum = minimum_;
    if (!packed_width_) {
      // An arithmetic progression has no carried dependency between stores;
      // the compiler can vectorize it on x86 and Apple Silicon.
      if constexpr (Emit)
        for (uint32_t i = 0; i < n; ++i)
          target[i] = std::bit_cast<Word>(Unsigned(last + Unsigned(i + 1) * minimum));
      last += Unsigned(n) * minimum;
    } else if constexpr (Emit) {
      for (uint32_t i = 0; i < n; ++i) {
        last += minimum + static_cast<Unsigned>(Unpack(bit_offset_ + uint64_t(i) * packed_width_));
        target[i] = std::bit_cast<Word>(last);
      }
    } else {
      Unsigned sum = 0;
      for (uint32_t i = 0; i < n; ++i)
        sum += static_cast<Unsigned>(Unpack(bit_offset_ + uint64_t(i) * packed_width_));
      last += Unsigned(n) * minimum + sum;
    }
    last_ = last;
    if constexpr (Emit) target += n;
    bit_offset_ += uint64_t(n) * packed_width_;
    mini_remaining_ -= n; remaining_ -= n; count -= n;
  }
}
void DeltaDecoder::Read(std::span<int32_t> out) {
  if (out.size() > remaining_) Invalid("invalid Parquet delta read count");
  Decode<true>(out, static_cast<uint32_t>(out.size()));
}
void DeltaDecoder::Read(std::span<int64_t> out) {
  if (out.size() > remaining_) Invalid("invalid Parquet delta read count");
  Decode<true>(out, static_cast<uint32_t>(out.size()));
}
void DeltaDecoder::Skip(uint32_t count) {
  if (width_ == 32) Decode<false>(std::span<int32_t>{}, count);
  else Decode<false>(std::span<int64_t>{}, count);
}
}  // namespace quixote::detail::parquet_scan
