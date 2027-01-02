// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "batch.h"
#include "sort.h"

namespace quixote::detail {
// Lets a sort compare numbers in place of texts that come as the numbers of dictionary entries (see Dictionary in utf8.h). It puts the
// entries of all dictionaries of all keys in one order, and gives each its place among the different texts there, its rank. So two rows
// have the same rank if and only if they have the same text, whatever dictionaries they are from, and a greater one if it is greater.
// The ranks are for one sort in memory. Nothing that leaves it has them: a run on disk has its texts.
class TextRanks {
 public:
  // Null if no key has only numbers, or if there are too many entries for it to pay. `has_room(bytes)` says whether it may take so many.
  template <class HasRoom>
  static std::unique_ptr<TextRanks> For(const std::shared_ptr<QueryBudget>& budget, std::span<const KeyOrder::Key> keys,
                                        std::span<const Batch> batches, uint64_t rows, std::size_t quantum, const HasRoom& has_room) {
    auto ranks = std::make_unique<TextRanks>(budget, keys, batches, rows, quantum);
    return ranks->entries_ && has_room(ranks->bytes()) ? std::move(ranks) : nullptr;
  }
  // Collects the dictionaries.
  TextRanks(const std::shared_ptr<QueryBudget>& budget, std::span<const KeyOrder::Key> keys, std::span<const Batch> batches, uint64_t rows,
            std::size_t quantum);
  // As in KeyOrder: some more of the work, and on Parallel all slices of order() come before the next step. Sorted if the ranks are there.
  KeyOrder::Status Step(bool parallel);
  bool done() const { return done_; }
  KeyOrder& order() { return *order_; }
  // The same keys, with the ranks for those that have them. Valid for as long as this is.
  std::span<const KeyOrder::Key> keys() const { return keys_; }

 private:
  // The most memory that it takes: two indexes to order the entries, and the ranks.
  uint64_t bytes() const { return entries_ * (2 * sizeof(KeyOrder::Entry) + sizeof(uint32_t)) + of_batch_.size() * sizeof(const uint32_t*); }
  std::shared_ptr<QueryBudget> budget_;
  BudgetResource resource_;
  const std::size_t quantum_;
  std::vector<KeyOrder::Key> keys_;
  std::pmr::vector<Batch> dictionaries_;          // Each is a column of texts.
  std::pmr::vector<uint64_t> numbers_, starts_;   // Of each dictionary, and where its ranks begin.
  std::pmr::vector<uint32_t> ranks_;
  std::pmr::vector<const uint32_t*> of_batch_;    // For each key that has ranks, those of each batch.
  std::optional<KeyOrder> order_;
  uint64_t entries_ = 0;
  std::size_t next_ = 0;  // Entries that have a rank.
  uint32_t rank_ = 0;
  bool done_ = false;
};
// How many sorts had ranks for their texts, for tests.
std::atomic<uint64_t>& SortsWithRanks();
}  // namespace quixote::detail
