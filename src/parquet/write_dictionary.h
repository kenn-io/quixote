// SPDX-License-Identifier: MIT
#pragma once
#include "swiss_table.h"
#include <cstdint>
#include <memory_resource>
#include <span>
#include <string_view>
#include <vector>

namespace quixote::detail::parquet_write {
// The different values of a column, each with a number that stands for it in the pages. A column has either words, the
// four or eight bytes of its values in the file, or texts, which borrow the batch leases of their row group.
class WriteDictionary {
 public:
  static constexpr size_t kBatch = SwissTable::kMiniBatchLength;

  explicit WriteDictionary(std::pmr::memory_resource* resource)
      : table_(resource), temporary_(resource, 8 * kBatch), words_(resource), present_(resource), texts_(resource) {}

  size_t size() const noexcept { return table_.num_inserted(); }
  std::span<const int64_t> words() const noexcept { return words_; }
  std::span<const std::string_view> texts() const noexcept { return texts_; }
  // What the values take on the dictionary page. Words have `lane` bytes there, and each text four more for its length.
  size_t bytes(size_t lane) const noexcept { return words_.size() * lane + texts_.size() * 4 + text_bytes_; }

  // Writes the numbers of at most kBatch values. With `add`, new values get the next numbers. Otherwise the answer is
  // false if one of the values is new.
  bool Number(std::span<const int64_t> words, bool add, uint32_t* numbers);
  bool Number(std::span<const std::string_view> texts, bool add, uint32_t* numbers);

 private:
  SwissTable table_;
  swiss_util::TempVectorStack temporary_;
  std::pmr::vector<int64_t> words_;
  std::pmr::vector<uint8_t> present_;  // The table wants to know which words are not null: all.
  std::pmr::vector<std::string_view> texts_;
  size_t text_bytes_ = 0;
};
}  // namespace quixote::detail::parquet_write
