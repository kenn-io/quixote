// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string_view>

namespace quixote::detail {
// Hash of string bytes for buckets and partitions chosen by low bits.
// libstdc++ and libc++ hash strings with well-mixed functions. MSVC's library uses
// FNV-1a, whose low bits depend only on the low bits of each byte: keys made of the
// bytes 0x00 and 0x10 would always share a partition. A 64-bit finalizer
// (MurmurHash3's) spreads every input bit into the low bits there.
inline std::size_t HashText(std::string_view text) noexcept {
  std::size_t hash = std::hash<std::string_view>{}(text);
#if defined(_MSVC_STL_VERSION)
  uint64_t mixed = hash;
  mixed ^= mixed >> 33;
  mixed *= UINT64_C(0xff51afd7ed558ccd);
  mixed ^= mixed >> 33;
  mixed *= UINT64_C(0xc4ceb9fe1a85ec53);
  mixed ^= mixed >> 33;
  hash = static_cast<std::size_t>(mixed);
#endif
  return hash;
}
}  // namespace quixote::detail
