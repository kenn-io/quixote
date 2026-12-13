// SPDX-License-Identifier: MIT
// Independent implementation of parquet-format's DELTA_BINARY_PACKED encoding.
#include "write_delta.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <type_traits>
#include <utility>

namespace quixote::detail::parquet_write {
using Bytes = std::pmr::vector<std::byte>;
namespace {
void Varint(Bytes& out, uint64_t value) {
  while (value >= 128) { out.push_back(std::byte((value & 127) | 128)); value >>= 7; }
  out.push_back(std::byte(value));
}
unsigned VarintSize(uint64_t value) {
  unsigned size = 1;
  while (value >= 128) { ++size; value >>= 7; }
  return size;
}
template<class Word> uint64_t Zigzag(Word value) {
  return Word((value << 1) ^ (Word{0} - (value >> (sizeof(Word) * 8 - 1))));
}
template<class Word> Word Load(const std::byte* bytes) {
  Word value; std::memcpy(&value, bytes, sizeof(value)); return value;
}
template<unsigned Width, std::size_t I, class Word>
void PackOne(std::array<uint64_t, (Width + 7) / 8>& packed, const Word* data) {
  constexpr unsigned bit = I * Width, shift = bit % 64;
  packed[bit / 64] |= uint64_t(data[I]) << shift;
  if constexpr (shift + Width > 64)
    packed[bit / 64 + 1] |= uint64_t(data[I]) >> (64 - shift);
}
template<unsigned Width, class Word, std::size_t... I>
void PackEight(const Word* data, std::byte* out, std::index_sequence<I...>) {
  std::array<uint64_t, (Width + 7) / 8> packed{};
  (PackOne<Width, I>(packed, data), ...);
  if constexpr (std::endian::native == std::endian::big)
    for (auto& word : packed) word = __builtin_bswap64(word);
  std::memcpy(out, packed.data(), Width);
}
template<unsigned Width, class Word>
void Pack(const Word* data, std::byte* out, std::size_t count) {
  while (count >= 8) {
    PackEight<Width>(data, out, std::make_index_sequence<8>{});
    data += 8; out += Width; count -= 8;
  }
  if (count) {
    std::array<Word, 8> tail{};
    std::copy_n(data, count, tail.data());
    PackEight<Width>(tail.data(), out, std::make_index_sequence<8>{});
  }
}
template<class Word, std::size_t... I>
constexpr auto Packers(std::index_sequence<I...>) {
  using Function = void (*)(const Word*, std::byte*, std::size_t);
  return std::array<Function, sizeof...(I)>{&Pack<I + 1, Word>...};
}
#if defined(__x86_64__) && defined(__GNUC__) && !defined(QUIXOTE_DISABLE_DELTA_AVX2)
#define QUIXOTE_DELTA_AVX2 1
#endif
template<class Word> struct ContiguousValues {
  std::span<const std::byte> values;
  Word First() { return Load<Word>(values.data()); }
  const std::byte* Block(std::size_t start, std::size_t, Word) {
    return values.data() + (start - 1) * sizeof(Word);
  }
};
template<class Word> struct StreamValues {
  void* context;
  DeltaRead read;
  std::array<Word, (sizeof(Word) == 4 ? 128 : 256) + 1> values;
  Word First() {
    read(context, std::as_writable_bytes(std::span(values).first(1)));
    return values[0];
  }
  const std::byte* Block(std::size_t, std::size_t count, Word last) {
    values[0] = last;
    read(context, std::as_writable_bytes(std::span(values).subspan(1, count)));
    return reinterpret_cast<const std::byte*>(values.data());
  }
};
template<bool Select, class Word, class Source>
bool Encode(std::size_t count, Source& values, Bytes& out) {
  using Signed = std::make_signed_t<Word>;
  // Match Arrow's block geometry, while keeping scratch fixed and context-local.
  constexpr unsigned block = sizeof(Word) == 4 ? 128 : 256, mini = block / 4;
  const auto plain_bytes = count * sizeof(Word);
  if constexpr (!Select) out.clear();
  if constexpr (Select) { if (count <= 1) return false; }
  const Word first = count ? values.First() : 0;
  Word last = first;
  auto header = [&] {
    Varint(out, block); Varint(out, 4); Varint(out, count); Varint(out, Zigzag(first));
  };
  if constexpr (!Select) header();
#ifdef QUIXOTE_DELTA_AVX2
  const bool avx2 = __builtin_cpu_supports("avx2");
#endif
  std::array<Word, block> deltas;
  for (std::size_t start = 1; start < count; start += block) {
    const auto n = std::min<std::size_t>(block, count - start);
    const auto* previous = values.Block(start, n, last);
    Signed minimum = std::numeric_limits<Signed>::max();
#ifdef QUIXOTE_DELTA_AVX2
    if (avx2 && n == block) {
      minimum = DifferenceBlock<block>(previous, deltas.data());
      last = Load<Word>(previous + n * sizeof(Word));
    } else
#endif
    {
      for (std::size_t i = 0; i < n; ++i) {
        const auto value = Load<Word>(previous + (i + 1) * sizeof(Word));
        deltas[i] = value - last; last = value;
        minimum = std::min(minimum, std::bit_cast<Signed>(deltas[i]));
      }
    }
    std::array<uint8_t, 4> widths{};
    std::size_t packed_bytes = 0;
    for (std::size_t m = 0; m * mini < n; ++m) {
      const auto length = std::min<std::size_t>(mini, n - m * mini);
      auto* data = deltas.data() + m * mini;
      Word maximum = 0;
#ifdef QUIXOTE_DELTA_AVX2
      if (avx2 && length == mini) maximum = ResidualBlock<mini>(data, static_cast<Word>(minimum));
      else
#endif
      {
        for (std::size_t i = 0; i < length; ++i) {
          data[i] -= static_cast<Word>(minimum); maximum |= data[i];
        }
      }
      widths[m] = std::bit_width(maximum);
      packed_bytes += mini * widths[m] / 8;
    }
    if constexpr (Select) {
      const auto header_bytes = start == 1 ?
        VarintSize(block) + 1 + VarintSize(count) + VarintSize(Zigzag(first)) : 0;
      const auto next_size = (start == 1 ? 0 : out.size()) + header_bytes +
        VarintSize(Zigzag(static_cast<Word>(minimum))) + 4 + packed_bytes;
      // Reject noisy pages before allocating; stop a later unprofitable trial
      // before packing it. The caller still owns the original PLAIN values.
      if ((start == 1 && next_size >= (n + 1) * sizeof(Word)) || next_size >= plain_bytes)
        return false;
      if (start == 1) { out.clear(); header(); }
    }
    Varint(out, Zigzag(static_cast<Word>(minimum)));
    for (auto width : widths) out.push_back(std::byte(width));
    for (std::size_t m = 0; m * mini < n; ++m) {
      const auto length = std::min<std::size_t>(mini, n - m * mini);
      const auto* data = deltas.data() + m * mini;
      const unsigned width = widths[m];
      if (!width) continue;
      const auto begin = out.size(); out.resize(begin + mini * width / 8, std::byte{0});
      // One dispatch per miniblock gives every eight-value group constant
      // shifts and store sizes, including a zero-padded final group.
      static constexpr auto packers = Packers<Word>(std::make_index_sequence<sizeof(Word) * 8>{});
      packers[width - 1](data, out.data() + begin, length);
    }
  }
  return out.size() < plain_bytes;
}
template<bool Select, class Word>
bool EncodeContiguous(std::span<const std::byte> values, Bytes& output) {
  ContiguousValues<Word> source{values};
  return Encode<Select, Word>(values.size() / sizeof(Word), source, output);
}
template<class Word>
bool EncodeStream(std::size_t count, void* context, DeltaRead read, Bytes& output) {
  StreamValues<Word> source{context, read};
  return Encode<true, Word>(count, source, output);
}
}
void PackIds(std::span<const uint32_t> ids, unsigned width, std::span<std::byte> output) {
  if (!width) return;
  static constexpr auto packers = Packers<uint32_t>(std::make_index_sequence<32>{});
  packers[width - 1](ids.data(), output.data(), ids.size());
}
void EncodeDelta(std::span<const std::byte> values, unsigned width, Bytes& output) {
  if ((width != 32 && width != 64) || values.size() % (width / 8))
    throw EngineError(ErrorCode::Internal, "invalid Parquet delta integer input");
  if (width == 32) EncodeContiguous<false, uint32_t>(values, output);
  else EncodeContiguous<false, uint64_t>(values, output);
}
bool TryEncodeDelta(std::span<const std::byte> values, unsigned width, Bytes& output) {
  if ((width != 32 && width != 64) || values.size() % (width / 8))
    throw EngineError(ErrorCode::Internal, "invalid Parquet delta integer input");
  return width == 32 ? EncodeContiguous<true, uint32_t>(values, output) : EncodeContiguous<true, uint64_t>(values, output);
}
bool TryEncodeDelta(std::size_t count, unsigned width, void* context, DeltaRead read, Bytes& output) {
  if ((width != 32 && width != 64) || !read || count > SIZE_MAX / (width / 8))
    throw EngineError(ErrorCode::Internal, "invalid Parquet delta integer stream");
  return width == 32 ? EncodeStream<uint32_t>(count, context, read, output) :
                       EncodeStream<uint64_t>(count, context, read, output);
}
}  // namespace quixote::detail::parquet_write
