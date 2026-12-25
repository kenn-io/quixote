// SPDX-License-Identifier: MIT
#pragma once
#include "decimal.h"
#include "write_metadata.h"
#include "write_dictionary.h"
#include <string_view>

namespace quixote::detail::parquet_write {
// How many bytes a value of a fixed width has on a PLAIN page, or 0 for texts.
size_t WordSize(Type);
// Adds values from a column to the words of a PLAIN page, without the nulls: `count` of them from the one at `index`.
void AppendWords(Type, const std::byte* values, const uint8_t* valid, size_t index, size_t count, Bytes& words);
// The least and the largest of the words of integers, if there are any.
std::pair<Int128, Int128> WordBounds(Type, std::span<const std::byte> words);

// Values without nulls: texts, or words of `lane` bytes.
struct PageValues {
  std::span<const std::string_view> texts;
  std::span<const std::byte> words;
  size_t lane;

  size_t size() const { return lane ? words.size() / lane : texts.size(); }
  bool empty() const { return !size(); }
  PageValues Part(size_t begin, size_t count) const {
    if (lane) return {{}, words.subspan(begin * lane, count * lane), lane};
    return {texts.subspan(begin, count), {}, 0};
  }
};

// The number of each value in the dictionary. With `add`, new values enter the dictionary. Otherwise the answer is false
// if one of them is new.
bool NumberValues(const PageValues& values, bool add, WriteDictionary& dictionary, std::span<uint32_t> numbers);
// The values of a dictionary in the order of their numbers, for the dictionary page. `lane` is the width of words.
void AppendEntries(const WriteDictionary& dictionary, size_t lane, Bytes& out);
// A data page of numbers, with the bits that a dictionary with so many entries needs, and the most that it can take.
void EncodeNumbers(std::span<const uint32_t> numbers, size_t entries, Bytes& out);
size_t MostNumbersSize(size_t count, size_t entries);
// Words are in `output` already. Texts are copied only after choosing the encoding.
ValueEncoding EncodePageValues(Type type, const PageValues& values, bool first_page,
                               std::shared_ptr<WriteDictionary>& dictionary, Bytes& dictionary_page, Bytes& output,
                               int64_t& byte_array_data_bytes, bool try_dictionary = true);
}  // namespace quixote::detail::parquet_write
