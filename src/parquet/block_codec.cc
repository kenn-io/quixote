// SPDX-License-Identifier: MIT
#include "block_codec.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>

namespace quixote::detail::parquet_block {
namespace {
using Bytes = std::pmr::vector<std::byte>;
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

// The fast loops for Snappy and LZ4 take whole tags, or sequences, with their data, by these rules:
//
// - They run only while the input has kMostRead bytes left, and the output kMostWritten. No step reads or
//   writes more than that, also where it copies more bytes than the tag says. LZ4 has longer steps too, and
//   checks the room for each of them before it takes it.
// - They check the distance of a copy against what is written so far before they copy from there.
// - They copy 16 bytes at a time. A copy from less than 16 bytes back overlaps itself and has a path of its own.
// - They take nothing that is invalid, very long, or that they cannot decide on. They stop before it, and
//   Advance, which goes step by step, copies it or says what is wrong. So all errors come from there.
constexpr size_t kMostLength = 64;
constexpr size_t kMostRead = 1 + kMostLength;
constexpr size_t kMostWritten = kMostLength;

struct SnappyTagInfo {
  uint8_t length;  // Of the data, 1 to 64, or 0 for a literal whose length stands behind the tag.
  uint8_t high;    // Bits 8 to 10 of the distance.
};
constexpr auto kSnappyTags = [] {
  std::array<SnappyTagInfo, 256> tags{};
  for (unsigned tag = 0; tag < 256; ++tag) {
    const uint8_t upper = tag >> 2;
    switch (tag & 3) {
      case 0: if (upper < 60) tags[tag] = {uint8_t(upper + 1), 0}; break;
      case 1: tags[tag] = {uint8_t(4 + (upper & 7)), uint8_t(tag >> 5)}; break;
      default: tags[tag] = {uint8_t(upper + 1), 0}; break;
    }
  }
  return tags;
}();
constexpr std::array<uint32_t, 4> kDistanceBits{0, 0xff, 0xffff, 0xffffffff};

inline void Copy16(std::byte* to, const std::byte* from) {
  std::array<std::byte, 16> block;
  std::memcpy(block.data(), from, 16);
  std::memcpy(to, block.data(), 16);
}
// Writes up to 15 bytes more.
inline void CopyLong(std::byte* to, const std::byte* from, size_t length) {
  for (size_t done = 0; done < length; done += 16) Copy16(to + done, from + done);
}

// Repeats the last `distance` bytes, 1 to 15 of them, before `to`. Writes in steps of 8 bytes.
inline void CopyPattern(std::byte* to, size_t distance, size_t length) {
  size_t done = 0;
  if (distance < 8) {
    for (; done < 8; ++done) to[done] = *(to + done - distance);
    // From here on, a multiple of the distance from 8 to 14 back has the same bytes. It is taken off a place
    // 8 bytes further on. So it stays behind the first byte of the pattern.
    distance *= (7 + distance) / distance;
  }
  for (; done < length; done += 8) {
    uint64_t word;
    std::memcpy(&word, to + done - distance, 8);
    std::memcpy(to + done, &word, 8);
  }
}
}  // namespace

uint32_t Decoder::ReadLittle(unsigned bytes) {
  if (bytes > input_.size()) Invalid("truncated Parquet compression block");
  uint32_t value = 0;
  for (unsigned i = 0; i < bytes; ++i) value |= uint32_t(input_[i]) << (8 * i);
  input_ = input_.subspan(bytes);
  return value;
}

void Decoder::Begin(ParquetCompression codec, std::span<const std::byte> input,
                    std::span<std::byte> output) {
  input_ = input;
  output_ = output;
  codec_ = codec;
  remaining_ = produced_ = 0;
  match_nibble_ = -1;
  if (codec == ParquetCompression::Snappy) {
    uint32_t length = 0;
    for (unsigned shift = 0;; shift += 7) {
      const auto byte = ReadLittle(1);
      if (shift == 28 && byte > 15) Invalid("invalid Snappy length");
      length |= (byte & 127) << shift;
      if (byte < 128) break;
    }
    if (length != output.size()) Invalid("Snappy length disagrees with Parquet page");
  } else if (input.empty()) Invalid("missing LZ4_RAW token");
}

void Decoder::StartLiteral(size_t length) {
  if (length > output_.size() - produced_ || length > input_.size())
    Invalid("invalid Parquet compression literal length");
  distance_ = 0;
  remaining_ = length;
}

void Decoder::StartCopy(size_t length, size_t distance) {
  if (!distance || distance > produced_ || length > output_.size() - produced_)
    Invalid("invalid Parquet compression match");
  distance_ = distance;
  remaining_ = length;
}

void Decoder::SnappyTag() {
  const auto tag = ReadLittle(1);
  const unsigned kind = tag & 3;
  if (!kind) {
    uint32_t length = tag >> 2;
    if (length >= 60) length = ReadLittle(length - 59);
    if (length >= output_.size() - produced_) Invalid("invalid Snappy literal length");
    StartLiteral(size_t(length) + 1);
  } else if (kind == 1) {
    StartCopy(4 + ((tag >> 2) & 7), ((tag & 224) << 3) | ReadLittle(1));
  } else {
    StartCopy(1 + (tag >> 2), ReadLittle(kind == 2 ? 2 : 4));
  }
}

size_t Decoder::Lz4Length(size_t nibble) {
  if (nibble < 15) return nibble;
  size_t length = 15;
  uint32_t next;
  do {
    next = ReadLittle(1);
    if (length > output_.size() || next > output_.size() - length)
      Invalid("invalid LZ4_RAW length");
    length += next;
  } while (next == 255);
  return length;
}

void Decoder::Lz4Sequence() {
  if (match_nibble_ >= 0) {
    // The final match must start at least 12 bytes before the block ends.
    if (output_.size() - produced_ < 12) Invalid("invalid LZ4_RAW match position");
    const auto distance = ReadLittle(2);
    const size_t code = Lz4Length(match_nibble_);
    // Match length is code + 4, and at least five literals must follow.
    if (code > output_.size() - produced_ - 4 - 5) Invalid("missing LZ4_RAW final literals");
    StartCopy(code + 4, distance);
    match_nibble_ = -1;
  } else {
    const auto token = ReadLittle(1);
    const auto length = Lz4Length(token >> 4);
    StartLiteral(length);
    match_nibble_ = token & 15;
    if (length == input_.size() && produced_ && length < 5)
      Invalid("short LZ4_RAW final literal run");
  }
}

void Decoder::SnappyTags(size_t& quantum) {
  // The caller wants no more than `quantum` bytes. A step produces no more than it may write.
  static_assert(kMostWritten >= kMostLength);
  const size_t room = std::min(quantum, output_.size() - produced_);
  if (input_.size() < kMostRead || room < kMostWritten) return;
  const auto* in = input_.data();
  auto* const begin = output_.data();
  auto* out = begin + produced_;
  // The last places where a step may begin.
  const auto* const last_in = in + (input_.size() - kMostRead);
  auto* const last_out = out + (room - kMostWritten);
  while (in <= last_in && out <= last_out) {
    const auto tag = uint8_t(*in);
    const auto info = kSnappyTags[tag];
    const size_t kind = tag & 3;
    const size_t length = info.length;
    uint32_t low;
    std::memcpy(&low, in + 1, sizeof(low));
    if constexpr (std::endian::native == std::endian::big) low = __builtin_bswap32(low);
    const size_t distance = (size_t{info.high} << 8) + (low & kDistanceBits[kind]);
    if (!length) break;
    if (kind && (distance < 16 || distance > size_t(out - begin))) {
      if (!distance || distance > size_t(out - begin)) break;
      CopyPattern(out, distance, length);
    } else {
      const auto* from = kind ? out - distance : in + 1;
      Copy16(out, from);
      if (length > 16) {
        Copy16(out + 16, from + 16);
        if (length > 32) {
          Copy16(out + 32, from + 32);
          Copy16(out + 48, from + 48);
        }
      }
    }
    // From the tag and not from the table: the next round waits for nothing but this.
    in += kind ? kind + 1 + (kind == 3) : size_t(tag >> 2) + 2;
    out += length;
  }
  const size_t count = out - (begin + produced_);
  input_ = input_.subspan(in - input_.data());
  produced_ += count;
  quantum -= count;
}

void Decoder::Lz4Sequences(size_t& quantum) {
  // Inside a sequence, Lz4Sequence takes the match.
  const size_t room = std::min(quantum, output_.size() - produced_);
  if (match_nibble_ >= 0 || input_.size() < kMostRead || room < kMostWritten) return;
  const auto* in = input_.data();
  const auto* const in_end = in + input_.size();
  auto* const begin = output_.data();
  auto* out = begin + produced_;
  auto* const out_end = out + room;
  // The last places where a step may begin.
  const auto* const last_in = in_end - kMostRead;
  auto* const last_out = out_end - kMostWritten;
  while (in <= last_in && out <= last_out) {
    // A short step reads the token, 16 bytes of literals and, behind up to 14 of them, 2 or 3 more. It writes up
    // to 14 literals and 32 bytes of the match. So at least 12 bytes of the output follow the literals, and 5 the
    // match, as the format wants it.
    const auto token = uint8_t(*in);
    size_t literals = token >> 4, length = (token & 15) + 4;
    const auto* next = in + 1;
    if (literals < 15) {
      Copy16(out, next);
    } else {
      const auto more = uint8_t(*next++);
      literals += more;
      // What is left must do for a short step as well.
      if (more == 255 || size_t(in_end - next) < literals + kMostRead || size_t(out_end - out) < literals + kMostWritten) break;
      CopyLong(out, next, literals);
    }
    auto* const match = out + literals;
    next += literals;
    const size_t distance = uint8_t(next[0]) | size_t{uint8_t(next[1])} << 8;
    next += 2;
    if (length == 19) {
      const auto more = uint8_t(*next);
      length += more;
      if (more == 255 || size_t(out_end - match) < length + kMostWritten) {
        // The literals are done, and Lz4Sequence goes on with the match.
        in = next - 2;
        out = match;
        match_nibble_ = 15;
        break;
      }
      ++next;
    }
    if (distance < 16 || distance > size_t(match - begin)) {
      if (!distance || distance > size_t(match - begin)) break;
      CopyPattern(match, distance, length);
    } else {
      Copy16(match, match - distance);
      Copy16(match + 16, match + 16 - distance);
      if (length > 32) CopyLong(match + 32, match + 32 - distance, length - 32);
    }
    in = next;
    out = match + length;
  }
  const size_t count = out - (begin + produced_);
  input_ = input_.subspan(in - input_.data());
  produced_ += count;
  quantum -= count;
}

bool Decoder::Advance(size_t& quantum) {
  for (;;) {
    if (!remaining_) {
      if (codec_ == ParquetCompression::Snappy) SnappyTags(quantum);
      else Lz4Sequences(quantum);
      if (input_.empty()) {
        if (produced_ != output_.size() ||
            (codec_ == ParquetCompression::Lz4Raw && match_nibble_ < 0))
          Invalid("incomplete Parquet compression block");
        return true;
      }
      if (!quantum) return false;
      if (codec_ == ParquetCompression::Snappy) SnappyTag();
      else Lz4Sequence();
      if (!remaining_) continue;
    }
    if (!quantum) return false;
    const size_t count = std::min(remaining_, quantum);
    auto* dest = output_.data() + produced_;
    if (distance_) {
      // Repeat the previous pattern, doubling the initialized range each copy.
      size_t copied = std::min(count, distance_);
      std::memcpy(dest, dest - distance_, copied);
      while (copied < count) {
        const size_t step = std::min(copied, count - copied);
        std::memcpy(dest + copied, dest, step);
        copied += step;
      }
    } else {
      std::memcpy(dest, input_.data(), count);
      input_ = input_.subspan(count);
    }
    quantum -= count;
    produced_ += count;
    remaining_ -= count;
  }
}

namespace {
// The encoder looks up every four bytes in a table that holds, for their hash, the last position where they stood.
// If the same bytes are still there, it extends the match in both directions, and writes the bytes since the last
// match and then the match. Both formats reach 64 KiB back with two bytes.
constexpr unsigned kMostHashBits = 14;
constexpr size_t kMostDistance = 65535;
constexpr size_t kLeastMatch = 4;
// No match begins in the last bytes of the input, so that sixteen can be read from each place before a match. LZ4
// wants twelve of them, and the last five bytes as they are.
constexpr size_t kTail = 16;

uint32_t Load32(const std::byte* at) {
  uint32_t word;
  std::memcpy(&word, at, sizeof(word));
  return word;
}

// How many bytes from `at` on are the same as those from `from` on, up to `end`.
size_t MatchLength(const std::byte* from, const std::byte* at, const std::byte* end) {
  const auto* const begin = at;
  for (; end - at >= 8; at += 8, from += 8) {
    uint64_t a, b;
    std::memcpy(&a, from, 8);
    std::memcpy(&b, at, 8);
    if (const auto different = a ^ b) {
      const auto bits = std::endian::native == std::endian::little ? std::countr_zero(different) : std::countl_zero(different);
      return size_t(at - begin) + bits / 8;
    }
  }
  while (at < end && *from == *at) ++at, ++from;
  return at - begin;
}

// Most literals are short. Those before a match can be copied as sixteen bytes. The last ones have no bytes behind them.
template <bool kBeforeMatch>
std::byte* Copy(std::byte* out, std::span<const std::byte> bytes) {
  if (kBeforeMatch && bytes.size() <= 16) Copy16(out, bytes.data());
  else if (!bytes.empty()) std::memcpy(out, bytes.data(), bytes.size());
  return out + bytes.size();
}

struct Snappy {
  static constexpr size_t kLastLiterals = 0;
  template <bool kBeforeMatch>
  static std::byte* Literals(std::byte* out, std::span<const std::byte> bytes) {
    if (bytes.empty()) return out;
    const auto n = static_cast<uint32_t>(bytes.size() - 1);
    if (n < 60) {
      *out++ = std::byte(n << 2);
    } else {
      const unsigned width = (std::bit_width(n) + 7) / 8;
      *out++ = std::byte((59 + width) << 2);
      for (unsigned i = 0; i < width; ++i) *out++ = std::byte(n >> (8 * i));
    }
    return Copy<kBeforeMatch>(out, bytes);
  }
  static std::byte* Match(std::byte* out, size_t distance, size_t length) {
    while (length) {
      // At most 64 at once. The rest should be long enough for the short form.
      const auto count = length <= 64 ? length : std::min(length - kLeastMatch, size_t{64});
      if (count >= 4 && count <= 11 && distance < 2048) {
        *out++ = std::byte((distance >> 8) << 5 | (count - 4) << 2 | 1);
        *out++ = std::byte(distance);
      } else {
        *out++ = std::byte((count - 1) << 2 | 2);
        *out++ = std::byte(distance);
        *out++ = std::byte(distance >> 8);
      }
      length -= count;
    }
    return out;
  }
  static std::byte* Sequence(std::byte* out, std::span<const std::byte> literals, size_t distance, size_t length) {
    return Match(Literals<true>(out, literals), distance, length);
  }
  static std::byte* Last(std::byte* out, std::span<const std::byte> literals) { return Literals<false>(out, literals); }
};

struct Lz4 {
  static constexpr size_t kLastLiterals = 5;
  static std::byte* Length(std::byte* out, size_t length) {
    if (length < 15) return out;
    for (length -= 15; length >= 255; length -= 255) *out++ = std::byte{255};
    *out++ = std::byte(length);
    return out;
  }
  template <bool kBeforeMatch>
  static std::byte* Literals(std::byte* out, std::span<const std::byte> bytes, size_t match) {
    *out++ = std::byte(std::min<size_t>(bytes.size(), 15) << 4 | std::min<size_t>(match, 15));
    return Copy<kBeforeMatch>(Length(out, bytes.size()), bytes);
  }
  static std::byte* Sequence(std::byte* out, std::span<const std::byte> literals, size_t distance, size_t length) {
    out = Literals<true>(out, literals, length - kLeastMatch);
    *out++ = std::byte(distance);
    *out++ = std::byte(distance >> 8);
    return Length(out, length - kLeastMatch);
  }
  static std::byte* Last(std::byte* out, std::span<const std::byte> literals) { return Literals<false>(out, literals, 0); }
};

template <class Format>
std::byte* EncodeBlock(std::span<const std::byte> input, std::pmr::vector<uint32_t>& table, std::byte* out) {
  size_t literal = 0;  // Where the bytes begin that are not written yet.
  if (input.size() > kTail) {
    const auto bits = std::min<unsigned>(kMostHashBits, std::bit_width(input.size()));
    // Zero is the position of the first bytes, so an empty slot needs no check of its own.
    table.assign(size_t{1} << bits, 0);
    const auto slot = [&](uint32_t word) -> uint32_t& { return table[(word * 2654435761U) >> (32 - bits)]; };
    const auto* const in = input.data();
    const auto* const end = in + input.size() - Format::kLastLiterals;
    const size_t last = input.size() - kTail;
    // The steps grow while nothing matches. So data that does not compress costs little.
    for (size_t pos = 1, misses = 0; pos <= last;) {
      const auto word = Load32(in + pos);
      const size_t from = std::exchange(slot(word), static_cast<uint32_t>(pos));
      const auto distance = pos - from;
      if (distance > kMostDistance || Load32(in + from) != word) {
        pos += 1 + misses++ / 32;
        continue;
      }
      misses = 0;
      const auto after = pos + kLeastMatch + MatchLength(in + from + kLeastMatch, in + pos + kLeastMatch, end);
      while (pos > literal && pos > distance && in[pos - 1] == in[pos - 1 - distance]) --pos;
      out = Format::Sequence(out, input.subspan(literal, pos - literal), distance, after - pos);
      literal = pos = after;
      if (pos <= last) slot(Load32(in + pos - 2)) = pos - 2;
    }
  }
  return Format::Last(out, input.subspan(literal));
}
}  // namespace

void Encode(ParquetCompression codec, std::span<const std::byte> input,
            std::pmr::vector<uint32_t>& table, Bytes& output) {
  if (input.size() > INT32_MAX)
    throw EngineError(ErrorCode::ResourceLimit, "Parquet block exceeds page size limit");
  // A match is at least a byte shorter than what it stands for, which pays for the tag of the bytes before it. Only
  // the lengths of long runs of literals remain, and these are less than a byte for 60. The rest is for the header, the
  // last literals and copies of sixteen bytes.
  output.resize(input.size() + input.size() / 60 + 32);
  auto* out = output.data();
  if (codec == ParquetCompression::Snappy) {
    uint32_t length = input.size();
    for (; length >= 128; length >>= 7) *out++ = std::byte((length & 127) | 128);
    *out++ = std::byte(length);
    out = EncodeBlock<Snappy>(input, table, out);
  } else {
    out = EncodeBlock<Lz4>(input, table, out);
  }
  output.resize(out - output.data());
}
}  // namespace quixote::detail::parquet_block
