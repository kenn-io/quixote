// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include "write_metadata.h"
#include "write_dictionary.h"
#include <string_view>

namespace quixote::detail::parquet_write {
// Read native, possibly unaligned words and widen narrow integers to INT32.
std::pair<Int128, Int128> PackIntegers(Type, std::span<const std::string_view>, Bytes&);
// The number of each value in the dictionary. Values of a fixed width come as the words of a PLAIN page as well. With
// `add`, new values enter the dictionary. Otherwise the answer is false if one of them is new.
bool NumberValues(std::span<const std::string_view> values, std::span<const std::byte> plain, bool add,
                  WriteDictionary& dictionary, std::span<uint32_t> numbers);
// The values of a dictionary in the order of their numbers, for the dictionary page. `lane` is the width of words.
void AppendEntries(const WriteDictionary& dictionary, size_t lane, Bytes& out);
// A data page of numbers, with the bits that a dictionary with so many entries needs, and the most that it can take.
void EncodeNumbers(std::span<const uint32_t> numbers, size_t entries, Bytes& out);
size_t MostNumbersSize(size_t count, size_t entries);
// Fixed-width pages enter with PLAIN already packed by the bounds pass.
// Variable-width pages copy their payload only after choosing the encoding.
ValueEncoding EncodePageValues(Type type, std::span<const std::string_view> values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes, bool try_dictionary = true);
}  // namespace quixote::detail::parquet_write
