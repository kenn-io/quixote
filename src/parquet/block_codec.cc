// SPDX-License-Identifier: MIT
#include "block_codec.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>

namespace quixote::detail::parquet_block {
namespace {
using Bytes = std::pmr::vector<std::byte>;
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

void SnappyLiteral(Bytes& out, std::span<const std::byte> literal) {
  if (literal.empty()) return;
  uint32_t n = literal.size() - 1;
  if (n < 60) {
    out.push_back(std::byte(n << 2));
  } else {
    const unsigned width = (std::bit_width(n) + 7) / 8;
    out.push_back(std::byte((59 + width) << 2));
    for (unsigned i = 0; i < width; ++i) out.push_back(std::byte(n >> (8 * i)));
  }
  out.insert(out.end(), literal.begin(), literal.end());
}

void Lz4Length(Bytes& out, size_t length) {
  if (length < 15) return;
  length -= 15;
  while (length >= 255) {
    out.push_back(std::byte{255});
    length -= 255;
  }
  out.push_back(std::byte(length));
}

void Lz4Literal(Bytes& out, std::span<const std::byte> literal, size_t match_code) {
  const size_t literals = std::min<size_t>(literal.size(), 15);
  out.push_back(std::byte((literals << 4) | std::min<size_t>(match_code, 15)));
  Lz4Length(out, literal.size());
  out.insert(out.end(), literal.begin(), literal.end());
}

// The fast loops for Snappy and LZ4 take whole tags, or sequences, with their data, by these rules:
//
// - They run only while the input has kMostRead bytes left, and the output kMostWritten. No step reads or
//   writes more than that, also where it copies more bytes than the tag says. LZ4 has longer steps too, and
//   checks the room for each of them before it takes it.
// - They check the distance of a copy against what is written so far before they copy from there.
// - They copy 16 bytes at a time. If the bytes repeat within less than 32, they come from registers. A load of what
//   the step before has just stored waits until that store is done, and a page took up to four times as long.
// - They take nothing that is invalid, very long, or that they cannot decide on. They stop before it, and
//   Advance, which goes step by step, copies it or says what is wrong. So all errors come from there.
constexpr size_t kMostLength = 64;
constexpr size_t kMostRead = 1 + kMostLength;
constexpr size_t kMostWritten = kMostLength + 32;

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

inline uint64_t LoadLittle(const std::byte* from) {
  uint64_t word;
  std::memcpy(&word, from, 8);
  return std::endian::native == std::endian::big ? __builtin_bswap64(word) : word;
}
inline void StoreLittle(std::byte* to, uint64_t word) {
  if (std::endian::native == std::endian::big) word = __builtin_bswap64(word);
  std::memcpy(to, &word, 8);
}

// For a pattern of 1 to 8 bytes.
struct ShortPattern {
  uint64_t mask;    // Its bytes in a word.
  uint64_t repeat;  // The product with this fills the word with it.
  uint8_t shift;    // The bits of the word before the place in the pattern where the next word begins.
  uint8_t step;     // The bytes of the most whole patterns in 16.
};
constexpr auto kShortPatterns = [] {
  std::array<ShortPattern, 9> patterns{};
  for (unsigned bytes = 1; bytes <= 8; ++bytes) {
    auto& pattern = patterns[bytes];
    pattern.mask = ~uint64_t{0} >> (64 - 8 * bytes);
    for (unsigned at = 0; at < 8; at += bytes) pattern.repeat |= uint64_t{1} << (8 * at);
    pattern.shift = uint8_t(8 * (8 % bytes));
    pattern.step = uint8_t(16 / bytes * bytes);
  }
  return patterns;
}();

// Repeats the last `distance` bytes, 16 to 31 of them, before `to`. Writes up to 30 bytes more than `length`.
inline void CopyLongPattern(std::byte* to, size_t distance, size_t length) {
  // The first and the last 16 bytes of the pattern. Clang keeps four words in registers, but two arrays on the stack.
  const uint64_t first = LoadLittle(to - distance), second = LoadLittle(to - distance + 8);
  const uint64_t third = LoadLittle(to - 16), fourth = LoadLittle(to - 8);
  for (size_t done = 0; done < length; done += distance) {
    auto* const end = to + done + distance;
    StoreLittle(to + done, first);
    StoreLittle(to + done + 8, second);
    StoreLittle(end - 16, third);
    StoreLittle(end - 8, fourth);
  }
}
// The same for 1 to 15 bytes. Writes up to 15 bytes more than `length`.
inline void CopyPattern(std::byte* to, size_t distance, size_t length) {
  if (length <= distance) {  // It does not repeat. In words, since a load of 16 bytes waits longer for the stores before.
    const uint64_t first = LoadLittle(to - distance), second = LoadLittle(to - distance + 8);
    StoreLittle(to, first);
    StoreLittle(to + 8, second);
    return;
  }
  // The first 16 bytes of the pattern without an end.
  uint64_t low = LoadLittle(to - distance), high;
  size_t step = distance;
  if (distance <= 8) {
    const auto& pattern = kShortPatterns[distance];
    low = (low & pattern.mask) * pattern.repeat;
    high = ((low >> pattern.shift) & pattern.mask) * pattern.repeat;
    step = pattern.step;
  } else {
    high = LoadLittle(to - 8) >> (8 * (16 - distance)) | low << (8 * (distance - 8));
  }
  for (size_t done = 0; done < length; done += step) {
    StoreLittle(to + done, low);
    StoreLittle(to + done + 8, high);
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
    const size_t written = out - begin;
    // A copy from nearer than this comes from registers. Up to 32 bytes from 16 to 31 back are faster without them.
    const size_t least = length > 32 ? 32 : std::min<size_t>(length, 16);
    if (kind && (distance < least || distance > written)) {
      if (!distance || distance > written) break;
      if (distance < 16) CopyPattern(out, distance, length);
      else CopyLongPattern(out, distance, length);
    } else {
      const auto* const from = (kind ? out : in + 1) - distance;  // The distance of a literal is 0.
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
    // to 14 literals and 33 bytes of the match. So at least 12 bytes of the output follow the literals, and 5 the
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
      if (length > 32) {
        if (distance < 32) {
          CopyLongPattern(match, distance, length);
        } else if (distance < 64 && length > 64) {
          // Twice as far back stand the same bytes, and they were written long enough ago for a load.
          Copy16(match + 32, match + 32 - distance);
          Copy16(match + 48, match + 48 - distance);
          CopyLong(match + distance, match - distance, length - distance);
        } else {
          CopyLong(match + 32, match + 32 - distance, length - 32);
        }
      }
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

void Encode(ParquetCompression codec, std::span<const std::byte> input,
            std::pmr::vector<uint32_t>& table, Bytes& output) {
  if (input.size() > INT32_MAX)
    throw EngineError(ErrorCode::ResourceLimit, "Parquet block exceeds page size limit");
  const bool snappy = codec == ParquetCompression::Snappy;
  output.clear();
  if (snappy) {
    uint32_t length = input.size();
    while (length >= 128) {
      output.push_back(std::byte((length & 127) | 128));
      length >>= 7;
    }
    output.push_back(std::byte(length));
  }

  // Both formats can use four-byte matches and a two-byte offset. Retain only
  // the most recent position per hash; size the budgeted table for this page.
  const unsigned bits = std::min<unsigned>(12, std::bit_width(input.size()));
  if (input.size() >= 12) table.assign(size_t{1} << bits, UINT32_MAX);
  size_t literal = 0, pos = 0;
  while (input.size() - pos >= 12) {
    uint32_t word;
    std::memcpy(&word, input.data() + pos, 4);
    auto& slot = table[(word * 2654435761U) >> (32 - bits)];
    const size_t prev = slot;
    slot = pos;
    if (prev >= pos || pos - prev > UINT16_MAX || std::memcmp(input.data() + prev, input.data() + pos, 4)) {
      ++pos;
      continue;
    }
    const size_t distance = pos - prev;
    size_t match = 4;
    // Leave the five final literals required by LZ4 block readers.
    const size_t limit = input.size() - pos - (snappy ? 0 : 5);
    while (match < limit && input[prev + match] == input[pos + match]) ++match;
    const auto literals = input.subspan(literal, pos - literal);
    if (snappy) {
      SnappyLiteral(output, literals);
      for (size_t left = match; left;) {
        const auto count = std::min<size_t>(left, 64);
        output.push_back(std::byte(((count - 1) << 2) | 2));
        output.push_back(std::byte(distance));
        output.push_back(std::byte(distance >> 8));
        left -= count;
      }
    } else {
      Lz4Literal(output, literals, match - 4);
      output.push_back(std::byte(distance));
      output.push_back(std::byte(distance >> 8));
      Lz4Length(output, match - 4);
    }
    pos += match;
    literal = pos;
  }
  if (snappy) SnappyLiteral(output, input.subspan(literal));
  else Lz4Literal(output, input.subspan(literal), 0);
}
}  // namespace quixote::detail::parquet_block
