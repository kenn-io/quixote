// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>

namespace quixote::detail {
// Whether the bytes are well-formed UTF-8: no truncated or overlong sequence,
// surrogate or value above U+10FFFF.
bool ValidUtf8(const uint8_t* data, size_t size) noexcept;
bool ValidUtf8Scalar(const uint8_t* data, size_t size) noexcept;
bool ValidUtf8Avx2(const uint8_t* data, size_t size) noexcept;
}
