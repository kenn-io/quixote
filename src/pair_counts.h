// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

#include "distinct_parts.h"
#include "grouping.h"

namespace quixote::detail {
// For tests: called by the context that hands over the last pairs, before it does anything else.
std::function<void()>& AfterLastPairs();

// Counts the different x for each key of a count(DISTINCT x), if there are few keys and x is a number. Else that takes two steps: the
// first one groups by the keys and x, which writes the keys down for every pair. Here each key gets a number, whatever it is made of,
// and the pairs of that and x go to the sets of DistinctParts.
//
// Each context looks up the keys of its rows in a table of its own, which is in the cache because they are few. Only for a key that is
// new there it asks for the number. The tables with these are divided by a hash of the key, so that contexts seldom wait for each other.
class PairCounts {
 public:
  // `pairs` is the first of the two steps, and `count` counts its groups by all keys but the last one, which is x.
  static bool Takes(const BoundPlan& pairs, const BoundPlan& count);
  // That pays if each key has 64 of all rows at least, and if a table of the keys fits into the cache of a context. But rows with the same
  // key often lie together, and then a context finds few keys where it is now and others later. So two of them compare what they have
  // found at different places: the hashes of the keys of its pairs, in order and each once.
  struct KeySample {
    std::pmr::vector<uint64_t> hashes;
    // How many there are, going by how many of them it has met once and twice. But the share of pairs whose key it has met once is also
    // how likely the next pair has a new key. If that is more than a little, as with what people search for, there is no end to them.
    // Then this is infinite.
    double keys = 0;
  };
  // Of the pairs from `begin` to `end`.
  static KeySample Sample(const GroupState& pairs, size_t begin, size_t end, size_t keys, std::pmr::memory_resource* memory);
  // What both say together: how many keys there are, going by how many of those of one context the other one has met as well. That is
  // infinite if it contradicts what each of them has found.
  struct Together {
    double keys;
    bool apart;  // They have hardly any in common, so most keys are still to come.
  };
  static Together Compare(const KeySample& a, const KeySample& b);
  // `rows` is zero if nobody knows it. Then it goes by these pairs.
  static bool AreFew(double keys, size_t pairs, uint64_t rows) {
    return keys <= kMostKeys && keys * kRowsEach <= static_cast<double>(std::max<uint64_t>(rows, 8 * pairs));
  }

  PairCounts(std::pmr::memory_resource* resource, std::shared_ptr<QueryBudget> budget, const BoundPlan& pairs, const BoundPlan& count,
             size_t contexts, size_t partitions, size_t block_rows);

  // A context first hands over the groups of the first step that it has made so far. Then it adds its rows here.
  bool HasTaken(size_t context) const { return contexts_[context].taken; }
  void Take(size_t context, GroupContext& from);
  void Add(size_t context, KernelScratch& scratch, std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection);

  // Whether far more keys have come than it seemed, while only a few million rows have been added. Later it would take too long to change
  // the way. Then all contexts stop, and each that comes takes some of the pairs back into groups of the first step. Returns whether that was
  // the last part, or nothing if none is left.
  bool TooManyKeys() const {
    const auto keys = keys_numbered_.load(std::memory_order_relaxed), rows = rows_added_.load(std::memory_order_relaxed);
    return keys > 2 * kMostKeys && rows < kRowsEach * keys && rows < kMostRowsToReturn;
  }
  std::optional<bool> Return(GroupContext& to, const BoundPlan& pairs);

  // After the input, any context that comes does a part of the work of each stage. A part of `Flush` is for one context, which may not come
  // any more. `Count` counts a partition, and `AddUp` adds up what all contexts have counted for some of the keys. They return whether that
  // was the last part of their stage, or nothing if none is left. Who has done the last one of all takes the groups.
  enum class Stage : uint8_t { Flush, Count, AddUp };
  Stage stage() const { return stage_.load(std::memory_order_acquire); }
  std::optional<bool> Flush(std::span<GroupContext> groups);
  std::optional<bool> Count(size_t context, size_t max_rows);
  std::optional<bool> AddUp();
  // Groups for all keys with their counts, in one context or in several.
  std::pmr::vector<GroupContext>& Finish();

 private:
  struct alignas(64) Context {
    explicit Context(std::pmr::memory_resource* r) : numbers(r), lanes(r), keys_of_rows(r), counts(r), missing(r) {}
    GroupContext keys;
    std::pmr::vector<int64_t> numbers;  // Of each group of `keys`.
    std::pmr::vector<int64_t> lanes, keys_of_rows;
    std::pmr::vector<int64_t> counts;
    std::pmr::vector<uint8_t> missing;  // Which keys have a row without x, by their numbers. It can be their only one.
    size_t part = SIZE_MAX;             // That it counts now.
    DistinctParts::Progress progress;
    bool taken = false;
  };
  static constexpr size_t kTileRows = 1024;
  static constexpr size_t kOwnCounts = 32768;  // With higher numbers all contexts add to the same counts.
  static constexpr uint64_t kMostKeys = 16384, kRowsEach = 64, kMostRowsToReturn = 4 << 20;
  // Numbers the keys behind those that have a number.
  void Number(const GroupState& keys, std::pmr::vector<int64_t>& numbers);
  void Miss(Context& c, int64_t number);

  std::pmr::memory_resource* resource_;
  const size_t keys_;
  const BoundPlan& count_;
  const BoundPlan plan_;       // By the keys alone, over the input rows,
  const BoundPlan plain_;      // and the same without an aggregate.
  const std::shared_ptr<const BoundExpr> x_;
  const bool counts_missing_;
  DistinctParts parts_;
  // Each key once. Its number is its group in one of these tables, times their number, plus the place of the table.
  struct alignas(64) Numbers { std::mutex mutex; };
  static constexpr size_t kTables = 64;
  std::array<Numbers, kTables> locks_;
  std::pmr::vector<GroupContext> tables_;
  size_t keys_found_ = 0, end_ = 0;  // How many there are in the end, and what is larger than all numbers.
  std::pmr::deque<Context> contexts_;
  std::pmr::vector<std::atomic<int64_t>> shared_;
  alignas(64) std::atomic<uint64_t> keys_numbered_{0}, rows_added_{0};
  alignas(64) std::atomic<size_t> next_flush_{0};
  std::atomic<size_t> flushes_{0}, next_part_{0}, counted_{0}, next_table_{0}, added_up_{0};
  std::atomic<Stage> stage_{Stage::Flush};
};
}  // namespace quixote::detail
