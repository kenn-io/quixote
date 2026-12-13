// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include "write_metadata.h"
#include "text_hash.h"
#include <string_view>
#include <unordered_map>

namespace quixote::detail::parquet_write {
// Keys borrow their row group's batch leases. Dictionary ids follow wire order.
struct DictionaryHash {
  size_t operator()(std::string_view value) const noexcept { return HashText(value); }
};
using WriteDictionary = std::pmr::unordered_map<std::string_view, uint32_t, DictionaryHash>;
// Read native, possibly unaligned words and widen narrow integers to INT32.
std::pair<Int128, Int128> PackIntegers(Type, std::span<const std::string_view>, Bytes&);
// Fixed-width pages enter with PLAIN already packed by the bounds pass.
// Variable-width pages copy their payload only after choosing the encoding.
ValueEncoding EncodePageValues(Type type, std::span<const std::string_view> values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes);
}  // namespace quixote::detail::parquet_write
