// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace quixote::detail {
// Writes two upper-case digits for each byte.
void HexBytes(std::string_view bytes, char* dst);
// Writes at most 16 upper-case digits without leading zeros and returns how many.
size_t HexNumber(uint64_t value, char* dst);
// Writes the MD5 digest (RFC 1321) as 32 lower-case digits.
void Md5Digest(std::string_view bytes, char* dst);
}  // namespace quixote::detail
