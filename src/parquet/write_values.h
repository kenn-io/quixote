// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include "write_metadata.h"
#include "write_dictionary.h"
#include <string_view>

namespace quixote::detail::parquet_write {
// Read native, possibly unaligned words and widen narrow integers to INT32.
std::pair<Int128, Int128> PackIntegers(Type, std::span<const std::string_view>, Bytes&);
// Fixed-width pages enter with PLAIN already packed by the bounds pass.
// Variable-width pages copy their payload only after choosing the encoding.
ValueEncoding EncodePageValues(Type type, std::span<const std::string_view> values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes);
}  // namespace quixote::detail::parquet_write
