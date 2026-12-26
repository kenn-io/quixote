// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory_resource>
#include <type_traits>
#include <vector>
#include "memory.h"
#include "quixote/error.h"

// The keys of groups lie row by row, beside a byte for each that says whether it is valid. Rows are compared and copied
// with their number of keys as a constant. With one that is known only at run time, each takes a call of memcmp or memcpy.
namespace quixote::detail {

template <class Fn>
decltype(auto) WithKeyCount(size_t keys, Fn fn) {
  switch (keys) {
    case 1: return fn(std::integral_constant<size_t, 1>{});
    case 2: return fn(std::integral_constant<size_t, 2>{});
    case 3: return fn(std::integral_constant<size_t, 3>{});
    case 4: return fn(std::integral_constant<size_t, 4>{});
    default: return fn(keys);
  }
}

struct KeyRows {
  const int64_t* keys;
  const uint8_t* valid;
};

// Writes the rows whose keys are not those of their groups to `out`, which may be `selected`. Returns their number.
// Without `Nullable` all keys are valid.
template <bool Nullable = true>
uint32_t DifferentKeys(size_t key_count, int count, const uint16_t* selected, const uint32_t* groups,
                       KeyRows rows, KeyRows stored, uint16_t* out) {
  return WithKeyCount(key_count, [=](auto width) {
    const auto compare = [=]<bool Selected>() {
      uint32_t found = 0;
      for (int i = 0; i < count; ++i) {
        const size_t row = Selected ? selected[i] : i, group = groups[row];
        uint64_t different = 0;
        for (size_t c = 0; c < width; ++c) different |= rows.keys[row * width + c] ^ stored.keys[group * width + c];
        if constexpr (Nullable)
          for (size_t c = 0; c < width; ++c) different |= rows.valid[row * width + c] ^ stored.valid[group * width + c];
        if (different) out[found++] = static_cast<uint16_t>(row);
      }
      return found;
    };
    return selected ? compare.template operator()<true>() : compare.template operator()<false>();
  });
}

// Adds the keys of the selected rows as new groups. Returns how many groups there are then.
inline size_t AppendKeys(size_t key_count, int count, const uint16_t* selected, KeyRows rows,
                         std::pmr::vector<int64_t>& keys, std::pmr::vector<uint8_t>& valid) {
  const size_t first = keys.size() / key_count, groups = first + count;
  if (groups > std::numeric_limits<uint32_t>::max()) throw EngineError(ErrorCode::ResourceLimit, "too many groups");
  keys.resize(CheckedSize(groups, key_count));
  valid.resize(CheckedSize(groups, key_count));
  WithKeyCount(key_count, [&, to_keys = keys.data() + first * key_count, to_valid = valid.data() + first * key_count](auto width) {
    for (int i = 0; i < count; ++i) {
      std::memcpy(to_keys + i * width, rows.keys + selected[i] * width, width * sizeof(int64_t));
      std::memcpy(to_valid + i * width, rows.valid + selected[i] * width, width);
    }
  });
  return groups;
}

}  // namespace quixote::detail
