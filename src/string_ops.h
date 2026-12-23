// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

#include "decimal.h"

namespace quixote::detail {
void GatherStringOffsets(const std::byte* offsets, std::span<const uint32_t> selection, int32_t* ends);
using ByteSearch = size_t (*)(std::string_view, char);
size_t FindByteScalar(std::string_view text, char byte);
size_t FindByteAvx2(std::string_view text, char byte);
ByteSearch NativeByteSearch();
using LiteralSearch = size_t (*)(std::string_view, std::string_view);
LiteralSearch NativeLiteralSearch();
size_t FindLiteralAvx2(std::string_view, std::string_view);

// A LIKE pattern with only percent wildcards between unanchored literals.
// Views borrow the bound expression's text for one evaluation batch.
struct LikeLiterals {
  std::string_view first, rest;
  static LikeLiterals Parse(std::string_view pattern);
  bool Matches(std::string_view text, LiteralSearch search) const;
};
bool ContainsString(std::string_view text, std::string_view needle, ByteSearch search);
bool LikeString(std::string_view text, std::string_view pattern, ByteSearch search);
bool LikeStringDynamic(std::string_view text, std::string_view pattern, char escape,
                       bool case_insensitive, ByteSearch search, bool& valid_pattern);
std::string_view TrimSpaces(std::string_view text, bool left, bool right);
std::string_view TrimCharacters(std::string_view text, std::string_view characters, bool left, bool right);
std::string_view SplitPart(std::string_view text, std::string_view delimiter, int64_t part);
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
void InitCapString(std::string_view text, char* dst);
int32_t AsciiCodePoint(std::string_view text);
size_t EncodeUtf8(uint32_t cp, char out[4]);
}
