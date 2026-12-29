// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <string_view>
#include <vector>

#include "decimal.h"

namespace quixote::detail {
// Whether the selected texts have at most `most` bytes. Throws if they have not and `most` exceeds 32-bit offsets.
bool GatherStringOffsets(const std::byte* offsets, std::span<const uint32_t> selection, int32_t* ends,
                         uint64_t most = UINT64_MAX);
using ByteSearch = size_t (*)(std::string_view, char);
size_t FindByteScalar(std::string_view text, char byte);
size_t FindByteAvx2(std::string_view text, char byte);
ByteSearch NativeByteSearch();
using LiteralSearch = size_t (*)(std::string_view, std::string_view);
// To ignore case, the literal must be ASCII without upper-case letters. The search then finds ASCII letters only.
LiteralSearch NativeLiteralSearch(bool ignore_case = false);
size_t FindLiteralAvx2(std::string_view, std::string_view);
size_t FindLiteralIgnoreCaseAvx2(std::string_view, std::string_view);

// A LIKE pattern with only percent wildcards between unanchored literals.
// Views borrow the bound expression's text for one evaluation batch.
struct LikeLiterals {
  std::string_view first, rest;
  // The pattern of an ILIKE with an s or a k. Each of them also matches a character outside ASCII.
  std::string_view recheck{};
  static LikeLiterals Parse(std::string_view pattern, bool ignore_case = false);
  bool Matches(std::string_view text, LiteralSearch search) const;
  // `search` must ignore case. Also finds the characters outside ASCII that it misses.
  bool MatchesIgnoringCase(std::string_view text, LiteralSearch search) const;
};
bool ContainsString(std::string_view text, std::string_view needle, ByteSearch search);
bool LikeString(std::string_view text, std::string_view pattern, ByteSearch search);
// The pattern is ASCII without upper-case letters.
bool ILikeString(std::string_view text, std::string_view pattern);
// Whether the text has a character outside ASCII that matches an ASCII letter when case is ignored.
bool HasOtherCaseOfAscii(std::string_view text);
bool LikeStringDynamic(std::string_view text, std::string_view pattern, char escape,
                       bool case_insensitive, ByteSearch search, bool& valid_pattern);
std::string_view TrimSpaces(std::string_view text, bool left, bool right);
std::string_view TrimCharacters(std::string_view text, std::string_view characters, bool left, bool right);
std::string_view SplitPart(std::string_view text, std::string_view delimiter, int64_t part);
// Appends the parts of `text` between the separators, or its characters if the separator is empty.
class StopCheck;
void SplitText(std::string_view text, std::string_view separator, std::pmr::vector<std::string_view>& parts, StopCheck& stop);
// `start` counts from one, or from the end when it is negative; zero is before the first
// character. A negative length takes the characters before `start`.
std::string_view Substring(std::string_view text, int64_t start, int64_t length);
std::string_view Substring(std::string_view text, Int128 start, Int128 length);
// Characters `first` to `last`, both included. Negative positions count from the end.
std::string_view SliceString(std::string_view text, Int128 first, Int128 last);
std::string_view LeftString(std::string_view text, uint64_t count, bool negative);
std::string_view RightString(std::string_view text, uint64_t count, bool negative);
void ReverseString(std::string_view text, char* dst);
using Utf8Counter = size_t (*)(std::string_view);
Utf8Counter NativeUtf8Counter();
size_t CountUtf8StartsScalar(std::string_view text);
size_t CountUtf8StartsAvx2(std::string_view text);
size_t CountCharacters(std::string_view text);
size_t PrefixBytes(std::string_view text, uint64_t chars, size_t* actual_chars = nullptr);
int64_t StrposString(std::string_view text, std::string_view needle, LiteralSearch search, Utf8Counter count);
// Both write the text with other cases of its letters, one character for one, and return its size there. Some letters of two
// bytes have another case of three, and none grows by more.
constexpr size_t LetterCaseRoom(size_t size) { return size + size / 2; }
size_t ChangeLetterCase(std::string_view text, char* to, bool lower) noexcept;
// The first letter of each word as Unicode has it in titles, mostly a capital, and the others in lower case. A word is made of
// letters and digits, and of all characters outside of ASCII that are no spaces.
size_t InitCapString(std::string_view text, char* to) noexcept;
int32_t AsciiCodePoint(std::string_view text);
size_t EncodeUtf8(uint32_t cp, char out[4]);
}
