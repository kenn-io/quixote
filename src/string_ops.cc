// SPDX-License-Identifier: MIT
#include "string_ops.h"
#include "nested_copy.h"
#include "string_search_block.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <iterator>
#include <span>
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

static size_t FindLiteralIgnoreCaseNeon(std::string_view text, std::string_view needle) {
  if (needle.empty()) return 0;
  const auto first = vdupq_n_u8(needle.front()), first_case = vdupq_n_u8(CaseBit(needle.front()));
  const auto last = vdupq_n_u8(needle.back()), last_case = vdupq_n_u8(CaseBit(needle.back()));
  const uint8x16_t weights = {1,2,4,8,16,32,64,128,1,2,4,8,16,32,64,128};
  return FindLiteralBlocks<16, true>(text, needle, [&](const char* a, const char* b) {
    const auto x = vorrq_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(a)), first_case);
    const auto y = vorrq_u8(vld1q_u8(reinterpret_cast<const uint8_t*>(b)), last_case);
    const auto bits = vandq_u8(weights, vandq_u8(vceqq_u8(x, first), vceqq_u8(y, last)));
    return vaddv_u8(vget_low_u8(bits)) | (unsigned(vaddv_u8(vget_high_u8(bits))) << 8);
  });
}
#endif

LiteralSearch NativeLiteralSearch(bool ignore_case) {
#if defined(QUIXOTE_HAS_STRING_AVX2)
  if (__builtin_cpu_supports("avx2")) return ignore_case ? FindLiteralIgnoreCaseAvx2 : FindLiteralAvx2;
#elif defined(__aarch64__)
  return ignore_case ? FindLiteralIgnoreCaseNeon : FindLiteralNeon;
#endif
  if (ignore_case) return FindLiteralScalar<true>;
  return [](std::string_view text, std::string_view needle) { return text.find(needle); };
}

LikeLiterals LikeLiterals::Parse(std::string_view pattern, bool ignore_case) {
  const auto whole = pattern;
  if (!pattern.starts_with('%') || !pattern.ends_with('%') ||
      pattern.find('_') != pattern.npos) return {};
  const auto start = pattern.find_first_not_of('%');
  if (start == pattern.npos) return {};
  pattern.remove_prefix(start);
  const auto end = pattern.find('%');
  return {pattern.substr(0, end), pattern.substr(end),
          ignore_case && pattern.find_first_of("sk") != pattern.npos ? whole : std::string_view{}};
}

// The only characters outside ASCII that match an ASCII letter when case is ignored: s and k.
static constexpr std::string_view kLongS = "\u017f", kKelvinSign = "\u212a";

bool HasOtherCaseOfAscii(std::string_view text) {
  unsigned char bits = 0;
  for (char c : text) bits |= static_cast<unsigned char>(c);
  if (bits < 0x80) return false;
  const auto search = NativeLiteralSearch();
  return search(text, kLongS) != text.npos || search(text, kKelvinSign) != text.npos;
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

bool LikeLiterals::MatchesIgnoringCase(std::string_view text, LiteralSearch search) const {
  return Matches(text, search) || (!recheck.empty() && HasOtherCaseOfAscii(text) && ILikeString(text, recheck));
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

// How many bytes of the text at `pos` match a lower-case ASCII character when case is ignored.
static size_t MatchIgnoringCase(std::string_view text, size_t pos, char lower) {
  if (LowerAscii(text[pos]) == lower) return 1;
  text.remove_prefix(pos);
  if (lower == 's' && text.starts_with(kLongS)) return kLongS.size();
  return lower == 'k' && text.starts_with(kKelvinSign) ? kKelvinSign.size() : 0;
}

// The next byte that MatchIgnoringCase may accept, or the size of the text.
static size_t FindIgnoringCase(std::string_view text, char lower) {
  const char other = lower == 's' ? kLongS.front() : lower == 'k' ? kKelvinSign.front() : lower;
  size_t i = 0;
  while (i < text.size() && LowerAscii(text[i]) != lower && text[i] != other) ++i;
  return i;
}

// To ignore case, the pattern must be ASCII without upper-case letters. Inlined, because a jump
// from LikeString costs short texts several percent.
template <bool IgnoreCase>
[[gnu::always_inline]] static inline bool MatchPattern(std::string_view text, std::string_view pattern, ByteSearch search) {
  size_t pos = 0, token = 0, retry = 0, after_percent = pattern.npos;
  while (pos < text.size()) {
    if (token < pattern.size() && pattern[token] == '%') {
      after_percent = ++token;
      retry = pos;
      if (token == pattern.size()) return true;
    } else if (token < pattern.size() && pattern[token] == '_') {
      pos = NextCharacter(text, pos);
      ++token;
    } else if (!IgnoreCase && token < pattern.size() && text[pos] == pattern[token]) {
      ++pos;
      ++token;
    } else if (const size_t bytes = IgnoreCase && token < pattern.size() ? MatchIgnoringCase(text, pos, pattern[token]) : 0) {
      pos += bytes;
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

bool LikeString(std::string_view text, std::string_view pattern, ByteSearch search) {
  return MatchPattern<false>(text, pattern, search);
}

bool ILikeString(std::string_view text, std::string_view pattern) {
  return MatchPattern<true>(text, pattern, FindIgnoringCase);
}

static int DecodeCodePoint(std::string_view s) {
  if (s.empty()) return -1;
  const auto c = static_cast<unsigned char>(s[0]);
  if (c < 128) return s.size() == 1 ? c : -1;
  const unsigned n = c >= 0xf0 ? 4 : c >= 0xe0 ? 3 : 2;
  if (c < 0xc2 || c > 0xf4 || n != s.size()) return -1;
  int value = c & (0x7f >> n);
  for (unsigned i = 1; i < n; ++i) {
    const auto byte = static_cast<unsigned char>(s[i]);
    if ((byte & 0xc0) != 0x80) return -1;
    value = (value << 6) | (byte & 63);
  }
  if ((n == 3 && value < 0x800) || (n == 4 && value < 0x10000) ||
      (value >= 0xd800 && value <= 0xdfff) || value >= 0x110000) return -1;
  return value;
}

struct CaseRange { int first, last, step, delta; };

static constexpr int MapCase(std::span<const CaseRange> ranges, int cp) {
  const auto it = std::lower_bound(ranges.begin(), ranges.end(), cp, [](const auto& r, int v) { return r.last < v; });
  return it != ranges.end() && cp >= it->first && (cp - it->first) % it->step == 0 ? cp + it->delta : cp;
}

static int SimpleCaseFold(int cp) {
  if (cp < 128) return (cp >= 'A' && cp <= 'Z') ? cp + 32 : cp;
  static constexpr CaseRange folds[] = {
#include "regex_casefold.inc"
  };
  return MapCase(folds, cp);
}

#include "letter_case.inc"

// The characters up to here have an array: Latin, Greek, Cyrillic, Armenian and Hebrew ones.
static constexpr int kNearLetters = 0x600;
static constexpr auto NearLetters(std::span<const CaseRange> ranges) {
  std::array<uint16_t, kNearLetters> letters{};
  for (int cp = 0; cp < kNearLetters; ++cp) letters[cp] = static_cast<uint16_t>(MapCase(ranges, cp));
  return letters;
}

size_t ChangeLetterCase(std::string_view text, char* to, bool lower) noexcept {
  static constexpr auto near_upper = NearLetters(kUpperCase), near_lower = NearLetters(kLowerCase);
  const auto& near = lower ? near_lower : near_upper;
  const std::span<const CaseRange> all = lower ? std::span<const CaseRange>(kLowerCase) : kUpperCase;
  const auto byte = [&](size_t i) { return static_cast<unsigned char>(text[i]); };
  char* const begin = to;
  for (size_t i = 0; i < text.size();) {
    const auto c = byte(i);
    if (c < 0x80) {
      *to++ = static_cast<char>(near[c]);
      ++i;
      continue;
    }
    if (c >= 0xc2 && c < 0xc0 + (kNearLetters >> 6) && i + 1 < text.size() && (byte(i + 1) & 0xc0) == 0x80) {
      const auto other = near[(c & 0x1f) << 6 | (byte(i + 1) & 0x3f)];
      i += 2;
      if (other >= 0x80 && other < 0x800) {
        *to++ = static_cast<char>(0xc0 | other >> 6);
        *to++ = static_cast<char>(0x80 | (other & 0x3f));
      } else {
        to += EncodeUtf8(other, to);
      }
      continue;
    }
    const auto next = NextCharacter(text, i);
    // No letter from U+3000 to U+9FFF has a case, and Chinese and Japanese texts consist of little else.
    const int cp = c >= 0xe3 && c <= 0xe9 ? -1 : DecodeCodePoint(text.substr(i, next - i));
    const int other = cp < 0 ? cp : MapCase(all, cp);
    if (other != cp) {
      to += EncodeUtf8(static_cast<uint32_t>(other), to);
      i = next;
    }
    while (i < next) *to++ = text[i++];
  }
  return static_cast<size_t>(to - begin);
}

static bool CharsMatch(std::string_view a, std::string_view b, bool case_insensitive) {
  if (!case_insensitive) return a == b;
  if (a.size() == 1 && b.size() == 1) {
    const auto ca = static_cast<unsigned char>(a[0]);
    const auto cb = static_cast<unsigned char>(b[0]);
    const unsigned char fa = (ca >= 'A' && ca <= 'Z') ? static_cast<unsigned char>(ca + 32) : ca;
    const unsigned char fb = (cb >= 'A' && cb <= 'Z') ? static_cast<unsigned char>(cb + 32) : cb;
    return fa == fb;
  }
  const int ca = DecodeCodePoint(a);
  const int cb = DecodeCodePoint(b);
  if (ca < 0 || cb < 0) return a == b;
  return SimpleCaseFold(ca) == SimpleCaseFold(cb);
}

static bool HasValidLikeEscape(std::string_view pattern, char escape) {
  if (escape == '\0') return true;
  for (size_t i = 0; i < pattern.size();) {
    if (pattern[i] == escape) {
      if (i + 1 >= pattern.size()) return false;
      i = NextCharacter(pattern, i + 1);
    } else {
      i = NextCharacter(pattern, i);
    }
  }
  return true;
}

bool LikeStringDynamic(std::string_view text, std::string_view pattern, char escape,
                       bool case_insensitive, ByteSearch search, bool& valid_pattern) {
  if (!HasValidLikeEscape(pattern, escape)) {
    valid_pattern = false;
    return false;
  }
  valid_pattern = true;
  if (!case_insensitive && escape == '\0') {
    return LikeString(text, pattern, search);
  }
  size_t pos = 0, token = 0, retry = 0, after_percent = pattern.npos;
  while (pos < text.size()) {
    if (token < pattern.size()) {
      const char pc = pattern[token];
      if (escape != '\0' && pc == escape) {
        const size_t pat_start = token + 1;
        const size_t pat_end = NextCharacter(pattern, pat_start);
        const size_t txt_end = NextCharacter(text, pos);
        if (CharsMatch(text.substr(pos, txt_end - pos),
                       pattern.substr(pat_start, pat_end - pat_start), case_insensitive)) {
          pos = txt_end;
          token = pat_end;
          continue;
        }
      } else if (pc == '%') {
        after_percent = ++token;
        retry = pos;
        if (token == pattern.size()) return true;
        continue;
      } else if (pc == '_') {
        pos = NextCharacter(text, pos);
        ++token;
        continue;
      } else {
        const size_t pat_end = NextCharacter(pattern, token);
        const size_t txt_end = NextCharacter(text, pos);
        if (CharsMatch(text.substr(pos, txt_end - pos),
                       pattern.substr(token, pat_end - token), case_insensitive)) {
          pos = txt_end;
          token = pat_end;
          continue;
        }
      }
    }
    if (after_percent != pattern.npos && retry < text.size()) {
      retry = NextCharacter(text, retry);
      token = after_percent;
      pos = retry;
    } else {
      return false;
    }
  }
  while (token < pattern.size() && pattern[token] == '%' && escape != '%') ++token;
  return token == pattern.size();
}

static size_t PrevCharacter(std::string_view text, size_t pos) {
  --pos;
  while (pos > 0 && (static_cast<unsigned char>(text[pos]) & 0xc0) == 0x80) --pos;
  return pos;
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

std::string_view TrimCharacters(std::string_view text, std::string_view characters, bool left, bool right) {
  // A whole UTF-8 character never matches in the middle of another one.
  while (left && !text.empty()) {
    const auto end = NextCharacter(text, 0);
    if (characters.find(text.substr(0, end)) == characters.npos) break;
    text.remove_prefix(end);
  }
  while (right && !text.empty()) {
    const auto begin = PrevCharacter(text, text.size());
    if (characters.find(text.substr(begin)) == characters.npos) break;
    text.remove_suffix(text.size() - begin);
  }
  return text;
}

void SplitText(std::string_view text, std::string_view separator, std::pmr::vector<std::string_view>& parts, StopCheck& stop) {
  if (separator.empty()) {
    for (size_t pos = 0; pos < text.size();) {
      const auto next = NextCharacter(text, pos);
      stop.Add(next - pos + sizeof(text));
      parts.push_back(text.substr(pos, next - pos));
      pos = next;
    }
    return;
  }
  for (;;) {
    const auto pos = separator.size() == 1 ? text.find(separator.front()) : text.find(separator);
    if (pos == text.npos) break;
    stop.Add(pos + sizeof(text));
    parts.push_back(text.substr(0, pos));
    text.remove_prefix(pos + separator.size());
  }
  parts.push_back(text);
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
  auto find = [&](size_t from = 0) {
    return delimiter.size() == 1 ? text.find(delimiter.front(), from) : text.find(delimiter, from);
  };
  if (part < 0) {
    // Count left-to-right: a reverse search would split overlapping delimiters differently.
    ++part;
    for (size_t pos = 0; (pos = find(pos)) != text.npos; pos += delimiter.size()) ++part;
    if (++part <= 0) return {};
  }
  while (--part) {
    const auto pos = find();
    if (pos == text.npos) return {};
    text.remove_prefix(pos + delimiter.size());
  }
  return text.substr(0, find());
}

static size_t AdvanceCharacters(std::string_view text, size_t pos, uint64_t count) {
  if (count >= text.size() - pos) return text.size();
  // NextCharacter inspects the bytes *after* the current one. Eight ASCII
  // bytes there guarantee eight one-byte steps, even on malformed input.
  while (count >= 8 && text.size() - pos > 8) {
    uint64_t next;
    std::memcpy(&next, text.data() + pos + 1, sizeof(next));
    if (next & 0x8080808080808080ULL) break;
    pos += 8;
    count -= 8;
  }
  while (pos < text.size() && count-- > 0) pos = NextCharacter(text, pos);
  return pos;
}

std::string_view Substring(std::string_view text, int64_t start, int64_t length) {
  if (start <= 0) return Substring(text, Int128{start}, Int128{length});
  const auto begin = AdvanceCharacters(text, 0, start - 1);
  return text.substr(begin, AdvanceCharacters(text, begin, length) - begin);
}

// The characters in [begin, end), counted from zero, that `text` has.
static std::string_view CharacterRange(std::string_view text, Int128 begin, Int128 end) {
  begin = std::max<Int128>(begin, 0);
  end = std::min<Int128>(end, text.size());  // There are no more characters than bytes.
  if (begin >= end) return {};
  const auto first = AdvanceCharacters(text, 0, static_cast<uint64_t>(begin));
  return text.substr(first, AdvanceCharacters(text, first, static_cast<uint64_t>(end - begin)) - first);
}

std::string_view Substring(std::string_view text, Int128 start, Int128 length) {
  start += start < 0 ? Int128{CountCharacters(text)} : Int128{-1};
  return CharacterRange(text, std::min(start, start + length), std::max(start, start + length));
}

std::string_view SliceString(std::string_view text, Int128 first, Int128 last) {
  if (first < 0 || last < 0) {
    const Int128 past_end = Int128{CountCharacters(text)} + 1;
    if (first < 0) first += past_end;
    if (last < 0) last += past_end;
  }
  return CharacterRange(text, first - 1, last);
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

// LENGTH counts bytes other than 10xxxxxx, including on malformed input.
size_t CountUtf8StartsScalar(std::string_view text) {
  return std::ranges::count_if(text, [](unsigned char c) { return (c & 0xc0) != 0x80; });
}

Utf8Counter NativeUtf8Counter() {
#if defined(QUIXOTE_HAS_STRING_AVX2)
  if (__builtin_cpu_supports("avx2") && __builtin_cpu_supports("popcnt")) return CountUtf8StartsAvx2;
#elif defined(__aarch64__)
  return [](std::string_view text) {
    size_t count = 0;
    while (text.size() >= 16) {
      const auto bytes = vld1q_s8(reinterpret_cast<const int8_t*>(text.data()));
      count += vaddvq_u8(vshrq_n_u8(vcgeq_s8(bytes, vdupq_n_s8(-64)), 7));
      text.remove_prefix(16);
    }
    return count + CountUtf8StartsScalar(text);
  };
#endif
  return CountUtf8StartsScalar;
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

int64_t StrposString(std::string_view text, std::string_view needle,
                     LiteralSearch search, Utf8Counter count) {
  if (needle.empty()) return 1;
  const size_t byte_pos = needle.size() == 1 ? text.find(needle.front()) : search(text, needle);
  if (byte_pos == std::string_view::npos) return 0;
  return byte_pos == 0 ? 1 : 1 + count(text.substr(0, byte_pos));
}

void InitCapString(std::string_view text, char* dst) {
  bool in_word = false;
  for (size_t pos = 0; pos < text.size();) {
    const auto c = static_cast<unsigned char>(text[pos]);
    if (c < 128) {
      const bool lower = c >= 'a' && c <= 'z';
      const bool upper = c >= 'A' && c <= 'Z';
      const bool digit = c >= '0' && c <= '9';
      if (lower || upper || digit) {
        if (!in_word) {
          dst[pos] = lower ? static_cast<char>(c - ('a' - 'A')) : static_cast<char>(c);
        } else {
          dst[pos] = upper ? static_cast<char>(c + ('a' - 'A')) : static_cast<char>(c);
        }
        in_word = true;
      } else {
        dst[pos] = static_cast<char>(c);
        in_word = false;
      }
      ++pos;
    } else {
      const size_t next = NextCharacter(text, pos);
      const auto ch = text.substr(pos, next - pos);
      std::memcpy(dst + pos, ch.data(), ch.size());
      in_word = !IsSpaceSeparator(ch);
      pos = next;
    }
  }
}

int32_t AsciiCodePoint(std::string_view text) {
  if (text.empty()) return 0;
  const auto c = static_cast<unsigned char>(text[0]);
  if (c < 128) return c;
  const unsigned n = c >= 0xf0 ? 4 : c >= 0xe0 ? 3 : 2;
  if (c < 0xc2 || c > 0xf4 || n > text.size()) return c;
  int32_t value = c & (0x7f >> n);
  for (unsigned i = 1; i < n; ++i) {
    const auto byte = static_cast<unsigned char>(text[i]);
    if ((byte & 0xc0) != 0x80) return c;
    value = (value << 6) | (byte & 63);
  }
  if ((n == 3 && value < 0x800) || (n == 4 && value < 0x10000) ||
      (value >= 0xd800 && value <= 0xdfff) || value >= 0x110000) return c;
  return value;
}

size_t EncodeUtf8(uint32_t cp, char out[4]) {
  if (cp < 0x80) {
    out[0] = static_cast<char>(cp);
    return 1;
  }
  if (cp < 0x800) {
    out[0] = static_cast<char>(0xc0 | (cp >> 6));
    out[1] = static_cast<char>(0x80 | (cp & 0x3f));
    return 2;
  }
  if (cp < 0x10000) {
    out[0] = static_cast<char>(0xe0 | (cp >> 12));
    out[1] = static_cast<char>(0x80 | ((cp >> 6) & 0x3f));
    out[2] = static_cast<char>(0x80 | (cp & 0x3f));
    return 3;
  }
  out[0] = static_cast<char>(0xf0 | (cp >> 18));
  out[1] = static_cast<char>(0x80 | ((cp >> 12) & 0x3f));
  out[2] = static_cast<char>(0x80 | ((cp >> 6) & 0x3f));
  out[3] = static_cast<char>(0x80 | (cp & 0x3f));
  return 4;
}
}
