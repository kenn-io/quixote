// SPDX-License-Identifier: MIT
#include "string_ops.h"
#include "string_search_block.h"
#include <cstring>
#if defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace quixote::detail {
// Returning the input length for a miss also composes with scalar tail scans.
size_t FindByteScalar(std::string_view text, char byte) {
  for (size_t i = 0; i < text.size(); ++i) if (text[i] == byte) return i;
  return text.size();
}

#if defined(__aarch64__)
static size_t FindByteNeon(std::string_view text, char byte) {
  const auto needle = vdupq_n_u8(static_cast<uint8_t>(byte));
  size_t i = 0;
  for (; text.size() - i >= 16; i += 16) {
    const auto block = vld1q_u8(reinterpret_cast<const uint8_t*>(text.data() + i));
    if (vmaxvq_u8(vceqq_u8(needle, block))) break;
  }
  return i + FindByteScalar(text.substr(i), byte);
}
#endif

#if defined(__aarch64__)
static size_t FindLiteralNeon(std::string_view text, std::string_view needle) {
  if (needle.empty()) return 0;
  const auto first = vdupq_n_u8(needle.front());
  const auto last = vdupq_n_u8(needle.back());
  const uint8x16_t weights = {1,2,4,8,16,32,64,128,1,2,4,8,16,32,64,128};
  return FindLiteralBlocks<16>(text, needle, [&](const char* a, const char* b) {
    const auto x = vld1q_u8(reinterpret_cast<const uint8_t*>(a));
    const auto y = vld1q_u8(reinterpret_cast<const uint8_t*>(b));
    const auto bits = vandq_u8(weights, vandq_u8(vceqq_u8(x, first), vceqq_u8(y, last)));
    return vaddv_u8(vget_low_u8(bits)) | (unsigned(vaddv_u8(vget_high_u8(bits))) << 8);
  });
}
#endif

LiteralSearch NativeLiteralSearch() {
#if defined(QUIXOTE_HAS_STRING_AVX2)
  if (__builtin_cpu_supports("avx2")) return FindLiteralAvx2;
#elif defined(__aarch64__)
  return FindLiteralNeon;
#endif
  return [](std::string_view text, std::string_view needle) { return text.find(needle); };
}

LikeLiterals LikeLiterals::Parse(std::string_view pattern) {
  if (!pattern.starts_with('%') || !pattern.ends_with('%') ||
      pattern.find('_') != pattern.npos) return {};
  const auto start = pattern.find_first_not_of('%');
  if (start == pattern.npos) return {};
  pattern.remove_prefix(start);
  const auto end = pattern.find('%');
  return {pattern.substr(0, end), pattern.substr(end)};
}

bool LikeLiterals::Matches(std::string_view text, LiteralSearch search) const {
  auto literal = first;
  auto remaining = rest;
  for (;;) {
    const auto pos = search(text, literal);
    if (pos == text.npos) return false;
    text.remove_prefix(pos + literal.size());
    auto start = remaining.find_first_not_of('%');
    if (start == remaining.npos) return true;
    remaining.remove_prefix(start);
    auto end = remaining.find('%');
    literal = remaining.substr(0, end);
    remaining.remove_prefix(end);
  }
}

ByteSearch NativeByteSearch() {
#if defined(QUIXOTE_HAS_STRING_AVX2)
  return __builtin_cpu_supports("avx2") ? FindByteAvx2 : FindByteScalar;
#elif defined(__aarch64__)
  return FindByteNeon;
#else
  return FindByteScalar;
#endif
}

bool ContainsString(std::string_view text, std::string_view needle, ByteSearch search) {
  if (needle.empty()) return true;
  while (text.size() >= needle.size()) {
    const auto candidates = text.substr(0, text.size() - needle.size() + 1);
    auto i = search(candidates, needle.front());
    if (i == candidates.size()) return false;
    text.remove_prefix(i);
    if (text.starts_with(needle)) return true;
    text.remove_prefix(1);
  }
  return false;
}

static size_t NextCharacter(std::string_view text, size_t pos) {
  ++pos;
  while (pos < text.size() && (static_cast<unsigned char>(text[pos]) & 0xc0) == 0x80) ++pos;
  return pos;
}

bool LikeString(std::string_view text, std::string_view pattern, ByteSearch search) {
  size_t pos = 0, token = 0, retry = 0, after_percent = pattern.npos;
  while (pos < text.size()) {
    if (token < pattern.size() && pattern[token] == '%') {
      after_percent = ++token;
      retry = pos;
      if (token == pattern.size()) return true;
    } else if (token < pattern.size() && pattern[token] == '_') {
      pos = NextCharacter(text, pos);
      ++token;
    } else if (token < pattern.size() && text[pos] == pattern[token]) {
      ++pos;
      ++token;
    } else if (after_percent != pattern.npos && retry < text.size()) {
      retry = NextCharacter(text, retry);
      token = after_percent;
      if (pattern[token] != '_' && pattern[token] != '%')
        retry += search(text.substr(retry), pattern[token]);
      pos = retry;
    } else return false;
  }
  while (token < pattern.size() && pattern[token] == '%') ++token;
  return token == pattern.size();
}

// Unicode Space_Separator (Zs). ASCII controls such as tab are not separators.
static bool IsSpaceSeparator(std::string_view character) {
  return character == " " || character == "\u00a0" || character == "\u1680" ||
         (character.size() == 3 && character >= "\u2000" && character <= "\u200a") ||
         character == "\u202f" || character == "\u205f" || character == "\u3000";
}

std::string_view TrimSpaces(std::string_view text, bool left, bool right) {
  while (left && !text.empty()) {
    auto end = NextCharacter(text, 0);
    if (!IsSpaceSeparator(text.substr(0, end))) break;
    text.remove_prefix(end);
  }
  while (right && !text.empty()) {
    size_t begin = text.size() - 1;
    while (begin && (static_cast<unsigned char>(text[begin]) & 0xc0) == 0x80) --begin;
    if (!IsSpaceSeparator(text.substr(begin))) break;
    text.remove_suffix(text.size() - begin);
  }
  return text;
}

std::string_view SplitPart(std::string_view text, std::string_view delimiter, int64_t part) {
  if (!part || text.empty()) return {};
  if (delimiter.empty()) {
    if (part < 0) {
      for (unsigned char byte : text) part += (byte & 0xc0) != 0x80;
      if (++part <= 0) return {};
    }
    return Substring(text, part, 1);
  }
  if (part < 0) {
    // Count left-to-right: a reverse search would split overlapping delimiters differently.
    ++part;
    for (size_t pos = 0; (pos = text.find(delimiter, pos)) != text.npos; pos += delimiter.size()) ++part;
    if (++part <= 0) return {};
  }
  while (--part) {
    const auto pos = text.find(delimiter);
    if (pos == text.npos) return {};
    text.remove_prefix(pos + delimiter.size());
  }
  return text.substr(0, text.find(delimiter));
}

std::string_view Substring(std::string_view text, int64_t start, int64_t length) {
  // SQL intersects the requested one-based interval with the string.
  if (start <= 0) {
    if (start <= 1 - length) return {};
    length -= 1 - start;
    start = 1;
  }
  size_t pos = 0;
  while (pos < text.size() && --start > 0) pos = NextCharacter(text, pos);
  const auto begin = pos;
  while (pos < text.size() && length-- > 0) pos = NextCharacter(text, pos);
  return text.substr(begin, pos - begin);
}

static size_t PrevCharacter(std::string_view text, size_t pos) {
  --pos;
  while (pos > 0 && (static_cast<unsigned char>(text[pos]) & 0xc0) == 0x80) --pos;
  return pos;
}

std::string_view LeftString(std::string_view text, uint64_t count, bool negative) {
  if (count == 0) return {};
  if (!negative) {
    size_t pos = 0;
    while (pos < text.size() && count-- > 0) pos = NextCharacter(text, pos);
    return text.substr(0, pos);
  }
  size_t end = text.size();
  while (end > 0 && count-- > 0) end = PrevCharacter(text, end);
  return text.substr(0, end);
}

std::string_view RightString(std::string_view text, uint64_t count, bool negative) {
  if (count == 0) return {};
  if (!negative) {
    size_t pos = text.size();
    while (pos > 0 && count-- > 0) pos = PrevCharacter(text, pos);
    return text.substr(pos);
  }
  size_t pos = 0;
  while (pos < text.size() && count-- > 0) pos = NextCharacter(text, pos);
  return text.substr(pos);
}

void ReverseString(std::string_view text, char* dst) {
  size_t pos = 0;
  while (pos < text.size()) {
    const size_t next = NextCharacter(text, pos);
    std::memcpy(dst + (text.size() - next), text.data() + pos, next - pos);
    pos = next;
  }
}

size_t CountCharacters(std::string_view text) {
  size_t pos = 0, count = 0;
  while (pos < text.size()) {
    pos = NextCharacter(text, pos);
    ++count;
  }
  return count;
}

size_t PrefixBytes(std::string_view text, uint64_t chars, size_t* actual_chars) {
  size_t pos = 0, seen = 0;
  while (pos < text.size() && seen < chars) {
    pos = NextCharacter(text, pos);
    ++seen;
  }
  if (actual_chars) *actual_chars = seen;
  return pos;
}

int64_t StrposString(std::string_view text, std::string_view needle) {
  if (needle.empty()) return 1;
  const size_t byte_pos = text.find(needle);
  if (byte_pos == std::string_view::npos) return 0;
  int64_t chars = 1;
  for (size_t i = 0; i < byte_pos; ++i)
    chars += (static_cast<unsigned char>(text[i]) & 0xc0) != 0x80;
  return chars;
}
}
