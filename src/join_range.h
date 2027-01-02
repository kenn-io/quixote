// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstdint>
#include <limits>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <utility>
#include <vector>
#include "kernels.h"

namespace quixote::detail {
struct JoinPlan;
class QueryState;

// The conditions of a join that give each probe row a range of a value of the build rows, such as b.t <= p.t AND b.t > p.t - 5.
struct RangeTerms {
  using Term = std::shared_ptr<const BoundExpr>;
  struct Bound {
    Term value;  // from the probe side
    bool inclusive;
    // Of a difference, such as p.t - b.t <= 5: what is added to the value, or subtracted from it. The bits are those of the difference,
    // or 0 if it is a floating-point number. Then the bound is a little too wide, and each pair still needs the test.
    Term shift{};
    bool minus = false;
    int bits = 64;
    bool is_exact() const { return bits; }
  };
  Term key;  // from the build side
  std::vector<Bound> lower, upper;
  // If the range ends at another value of the build row, as in b.begin <= p.t AND b.end > p.t: `key` is the begin, `end` the
  // end, and `reach` what it has to reach.
  Term end;
  std::optional<Bound> reach;
  Term end_term;  // the condition that says so
  std::vector<Term> rest;  // the other conditions

  // Nothing if the filter of the join has no such conditions.
  static std::optional<RangeTerms> Find(const JoinPlan& plan);
};

// For tests.
struct RangeSearchLimits {
  std::atomic<bool> off{false};         // Joins test all rows of a key.
  std::atomic<uint64_t> orders{0};      // Counts the keys that get an order.
  std::atomic<uint64_t> readings{0};    // If set, the query takes the memory back before the reading with this number.
  std::atomic<void (*)()> before_publish{nullptr};  // Called with an order that nobody else can see yet.
  // A sort of so many rows is long. Who needs the order of the key waits for it.
  std::atomic<uint32_t> long_sort{1 << 16};
  // About so many build rows tell how many have the same key. Only if there are more than 256 times as many, it takes more of them.
  std::atomic<uint32_t> counted{1 << 14};
  // Largest index block the search will allocate; defaults to what size_t can address.
  std::atomic<uint64_t> max_index_bytes{std::numeric_limits<std::size_t>::max()};
};
RangeSearchLimits& RangeLimits();

// Finds the build rows in a range among those with the same join key, without a look at each of them. The rows of a key are put
// in the order of the range value once enough of them were tested one by one, and until then the join goes on with that. So it
// costs nothing where keys have few rows or few probe rows ask for them.
//
// One thread makes the order of a key, and the others test its rows one by one until it is there. Only where that is a waste, since
// a key has very many rows, they leave their thread to other work until then.
// The search only takes memory that is free. If the query needs that for something else, it gets all of it back, and the join
// goes on without the order for good. So no query fails that has enough memory without the search.
class RangeSearch {
  struct Reader;

 public:
  // The fewest rows of a key that are worth an order. If the keys have less than kMany, each has to be asked for more often until
  // the memory for the order pays: with ten rows for each key and ten that ask for them, many threads were slower with an order.
  static constexpr uint32_t kFewest = 4, kMany = 16;
  static constexpr uint32_t kBlock = 1024;  // the most probe rows for one Bind
  static constexpr uint32_t none = UINT32_MAX;

  RangeSearch(const JoinPlan& plan, RangeTerms terms, std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
              size_t contexts);
  ~RangeSearch();
  RangeSearch(const RangeSearch&) = delete;
  RangeSearch& operator=(const RangeSearch&) = delete;

  // A part of the order of a key.
  struct Place {
    uint32_t begin, end;
    bool exact;  // Every row there fits. Otherwise the condition for `end` still has to be tested.
  };
  // Computes the bounds for the next block of probe rows of a context. Returns false if there is no memory for them or one of them is
  // an error. Then the join tests the rows of the block one by one. Not while the caller has a Reading.
  bool Bind(size_t context, const Batch& probe, uint64_t begin, uint32_t count) noexcept;

  // Keeps the memory of the order while a thread reads it. Whoever has one must not allocate, see `spare_readings`.
  class Reading {
   public:
    Reading() = default;
    Reading(Reading&& other) noexcept : reader_(std::exchange(other.reader_, nullptr)) {}
    Reading& operator=(Reading&&) = delete;
    ~Reading() {
      if (!reader_) return;
      --spare_readings;
      reader_->reads.store(false, std::memory_order_release);
    }
    explicit operator bool() const noexcept { return reader_; }

   private:
    friend class RangeSearch;
    explicit Reading(Reader* reader) noexcept : reader_(reader) {}
    Reader* reader_ = nullptr;
  };
  // Whether keys can have an order. False again once the query has taken the memory back.
  bool ready() const noexcept { return ready_.load(std::memory_order_acquire) && !gone_.load(std::memory_order_relaxed); }
  // Nothing if there is no order, or not any more.
  Reading Read(size_t context) noexcept;

  // Where the rows for a probe row of the block are in the order. Nothing if the key, whose first build row is `head`, has none.
  std::optional<Place> Find(const Reading& reading, uint32_t head, uint32_t row) const noexcept;
  bool HasOrder(const Reading&, uint32_t head) const noexcept { return State(head).load(std::memory_order_acquire) >= kPlaced; }
  uint32_t RowAt(const Reading&, uint32_t place) const noexcept { return rows_[place]; }
  // Whether another thread is at a long sort of the key. It wakes the query after that.
  bool IsInLongSort(const Reading&, uint32_t head) const noexcept { return State(head).load(std::memory_order_acquire) == kLongSort; }

  // Until it is ready: counts rows that were tested one by one for `probes` probe rows, and gets the memory for the order of all
  // keys once that is worth it. Not while the caller has a Reading.
  void Tested(size_t context, uint64_t tests, uint32_t probes, std::span<const Batch> build, uint32_t build_rows, uint64_t free,
              const QueryState& query) {
    if (tests < uint64_t{kFewest} * probes || off_.load(std::memory_order_relaxed)) return;
    const uint64_t worth = uint64_t{build_rows} * (tests < uint64_t{kMany} * probes ? 16 : 1);
    if (tests_.fetch_add(tests, std::memory_order_relaxed) + tests < worth || making_.exchange(true)) return;
    Prepare(context, build, build_rows, free, query);
  }

  // The same at once, for build rows that came back from disk. The join has read only as many of them as leave room for the order.
  // Returns whether it is ready. Nobody else has the search yet.
  bool PrepareNow(std::span<const Batch> build, uint32_t build_rows, uint64_t free, const QueryState& query) {
    from_disk_ = making_ = true;
    Prepare(0, build, build_rows, free, query);
    return ready();
  }
  // The order takes at most half of what is free, and gives it back if the query needs it.
  static constexpr uint64_t kShare = 2;
  // What the order of so many rows takes.
  static uint64_t Bytes(const RangeTerms& terms, uint64_t rows) noexcept { return (terms.end ? 2 : 1) * 8 * (rows + Places(rows)) + 8 * ((rows + 63) / 64) + 4 * (rows + Places(rows)); }
  // What the order takes for a build row then, and a sort of its key for a while. `index` is what the index may take, which is a high
  // guess. So with an index there is room for the ends of the rows.
  static uint64_t RowBytes(const RangeTerms& terms, uint64_t index) noexcept { return std::max<uint64_t>(index + 40, terms.end ? 64 : 0); }

  // After that: counts the rows of one key, and makes its order if that is worth it now. `next(row)` is the next build row with
  // the same key, or `none`. Not while the caller has a Reading. Returns whether others can wait for this. Then the caller has to
  // wake the query.
  template <class Next>
  bool TestedKey(size_t context, uint32_t head, uint32_t tests, const QueryState& query, const Next& next) {
    const auto reading = Read(context);
    if (!reading) return false;
    const auto tested = Claim(head, tests);
    if (!tested) return false;
    // Now this thread alone works at the key. Until Publish() has set the state of `head`, nobody else reads what it writes.
    const auto long_sort = RangeLimits().long_sort.load(std::memory_order_relaxed);
    uint32_t count = 0;
    bool sorted = true;
    auto before = INT64_MIN;
    for (auto row = head; row != none; row = next(row)) {
      if (++count > tested || (count % 1024 == 0 && Stops(query))) return Leave(head, tested), false;
      if (IsAbsent(row)) continue;
      sorted &= keys_[row] >= before;
      before = keys_[row];
    }
    if (count < kFewest || (!sorted && tested < SortCost(count))) return Leave(head, tested), false;
    const bool is_long = count >= long_sort;
    if (is_long) State(head).store(kLongSort, std::memory_order_relaxed);
    const auto place = used_.fetch_add(count + 1, std::memory_order_relaxed) + 1;
    auto end = place;
    for (auto row = head; row != none; row = next(row)) {
      if (--count % 1024 == 0 && Stops(query)) return is_long;
      if (IsAbsent(row)) continue;
      times_[end] = keys_[row];
      rows_[end++] = row;
    }
    if (sorted || Sort(place, end - place, query)) Publish(head, place, end - place, query);
    else State(head).store(kWorking, std::memory_order_relaxed);  // Without memory to sort, this key never gets an order.
    return is_long;
  }

  // The condition without what a search settles, and that with the condition for `end`.
  const BoundPlan& rest(bool exact) const noexcept { return exact ? rest_ : rest_with_end_; }
  // By what the order goes, for one build row, and for these rows of `count` pairs with the columns of both sides.
  int64_t KeyOf(const Batch& build, uint32_t row) const;
  std::pmr::vector<int64_t> KeysOf(std::span<const Column> both, std::span<const uint32_t> rows, uint32_t count) const;

 private:
  // Each order has at least kFewest rows, and one place in front of them.
  static constexpr uint64_t Places(uint64_t rows) noexcept { return rows + rows / kFewest + 1; }
  static constexpr uint32_t kPlaced = uint32_t{1} << 31, kLongSort = kPlaced - 1, kWorking = kPlaced - 2, kExact = kPlaced;
  // How many tests a sort of so many rows is worth.
  static uint64_t SortCost(uint32_t rows) noexcept { return uint64_t{rows} * std::max(1, static_cast<int>(std::bit_width(rows)) / 4); }

  std::atomic_ref<uint32_t> State(uint32_t head) const noexcept { return std::atomic_ref<uint32_t>(state_[head]); }
  bool IsAbsent(uint32_t row) const noexcept { return has_absent_ && (absent_[row / 64] >> (row % 64) & 1); }
  void Prepare(size_t context, std::span<const Batch> build, uint32_t rows, uint64_t free, const QueryState& query);
  uint32_t Claim(uint32_t head, uint32_t tests) const noexcept;
  void Leave(uint32_t head, uint32_t tests) const noexcept { State(head).store(tests, std::memory_order_relaxed); }
  bool Sort(uint32_t place, uint32_t count, const QueryState& query) noexcept;
  void Publish(uint32_t head, uint32_t place, uint32_t count, const QueryState& query) noexcept;
  // Whether nobody needs the order any more. A key can have so many rows that work on it takes a while.
  bool Stops(const QueryState& query) const noexcept;
  // Computes values for the search. Nothing of that stays in the scratch of a context, which nobody can take back.
  Batch Compute(const BoundPlan& plan, std::span<const Column> columns, uint64_t begin, uint32_t count, Selection rows = {}) const;
  void GiveBack() noexcept;
  void Free() noexcept;

  const RangeTerms terms_;
  BoundPlan bounds_, build_values_, pair_key_, rest_, rest_with_end_;
  const std::shared_ptr<BudgetResource> resource_;
  const std::shared_ptr<QueryBudget> budget_;

  // One block of memory with all of these, by build row or by place. A key has the number of its rows and kExact in front of its
  // first place.
  void* block_ = nullptr;
  size_t block_bytes_ = 0;
  uint32_t* state_ = nullptr;   // Of the first row of a key: the tests so far, kWorking, kLongSort, or kPlaced + its first place.
  int64_t* keys_ = nullptr;     // of each build row
  int64_t* ends_ = nullptr;     // of each build row, if the terms have an `end`
  uint64_t* absent_ = nullptr;  // a bit for each build row whose key or end is null
  bool has_absent_ = false;
  bool has_differences_ = false;  // Whether a bound comes from one. Then these are the least and the greatest key and end of the build rows.
  std::array<std::pair<int64_t, int64_t>, 2> extremes_{{{INT64_MAX, INT64_MIN}, {INT64_MAX, INT64_MIN}}};
  uint32_t* rows_ = nullptr;    // the build rows in order
  int64_t* times_ = nullptr;    // their keys
  int64_t* tops_ = nullptr;     // the latest end among the rows of the key up to this one

  std::atomic<uint64_t> tests_{0};
  std::atomic<uint32_t> used_{0};
  // All threads read these in each step, and they change once. So they share no cache line with the counters.
  alignas(64) std::atomic<bool> ready_{false};
  std::atomic<bool> making_{false}, off_{false};
  // See GiveBack. A thread says that it reads and then looks at `gone_`. The other one sets `gone_` and then looks who reads. So one
  // of the two sees the other.
  std::atomic<bool> gone_{false}, freed_{false};
  struct Bounds {
    std::array<int64_t, kBlock> low, high, reach;  // all inclusive
  };
  struct alignas(64) Reader {
    std::atomic<bool> reads{false};
    Bounds* bounds = nullptr;  // The context uses it only while it reads.
  };
  std::vector<Reader> readers_;
  bool registered_ = false, from_disk_ = false;
};
}  // namespace quixote::detail
