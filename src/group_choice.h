// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "runtime_filter.h"
#include "scan.h"
#include <atomic>
#include <memory>
#include <memory_resource>
#include <optional>
#include <span>
#include <vector>

namespace quixote::detail {

// Chooses the groups of a LIMIT that has no ORDER BY.
//
// The order of groups is unspecified, so any `groups` of them are a correct
// page, as long as each one is complete. The first context that has seen that
// many different keys fixes a test that those keys pass. From then on every
// context drops the rows that fail it before it groups them.
//
// The test reads nothing but the key. So a group whose key passes has all of
// its rows, and it does no harm that a few keys pass by accident. A group whose
// key fails may have lost rows. A context can hold such groups from the rows it
// took before the test was fixed, so every emitted batch goes through Keep.
//
// Anything else that drops rows because of the choice, such as a scan that
// skips pages, must drop only rows that fail this test. The scan's filter tests
// one integer key and skips whole ranges that hold none of its chosen values.
// So that key passes here only if its value was chosen, not by accident.
class GroupChoice {
 public:
  using Keys = std::span<const std::shared_ptr<const BoundExpr>>;
  // Above this many groups the test no longer fits in the second-level cache.
  static constexpr size_t kMaxGroups = 16384;
  // What one context can allocate for each group before the test is fixed: a
  // sampled key and two filters.
  static constexpr size_t kGroupBytes = 288;
  // What one context can allocate besides: the list of the rows that pass, as
  // long as a batch of 32,768 rows, and the shorter list that it replaces.
  static constexpr size_t kContextBytes = 192 << 10;

  // Whether a row can be dropped before `expr` is evaluated without hiding an
  // error that the row would raise.
  static bool CanSkip(const BoundExpr& expr);

  GroupChoice(std::pmr::memory_resource* resource, Keys keys, size_t groups, size_t contexts);
  ~GroupChoice();
  GroupChoice(const GroupChoice&) = delete;
  GroupChoice& operator=(const GroupChoice&) = delete;

  // The rows of the batch to group. The span is valid until this context's
  // next call.
  Selection Select(size_t context, KernelScratch& scratch, std::span<const Column> input,
                   uint64_t begin, uint64_t count, Selection selection);
  // The groups of a finished batch that are complete, or nothing if none is.
  // The batch starts with the key columns.
  std::optional<Batch> Keep(const std::shared_ptr<QueryBudget>& budget, Batch groups) const;

  // The input column whose values can be tested on their own, if there is one.
  std::optional<size_t> TestedColumn() const;
  // Filters for ScanWork, given the column's place among the scan's filter
  // columns. They accept every value until the test is fixed. Only for a column
  // without nulls: a scan filter drops them.
  void BindScan(size_t filter_column);
  std::span<const ScanKeyFilter> ScanFilters() const;

 private:
  struct Seen {
    uint64_t hash;
    int64_t lane;
    bool valid;
  };
  struct alignas(64) Context {
    explicit Context(std::pmr::memory_resource* resource) : seen(resource), rows(resource), hashes(resource) {}
    // Distinct keys of the rows this context has sampled, by hash.
    std::pmr::vector<Seen> seen;
    // Batches to let pass before the next sample, and the last such pause.
    uint32_t skip = 0, pause = 0;
    std::pmr::vector<uint32_t> rows;
    std::pmr::vector<uint64_t> hashes;
  };
  struct Test {
    explicit Test(std::pmr::memory_resource* resource) : chosen_lanes(resource) {}
    bool Chose(int64_t lane) const;

    // The integer key's chosen values, in order, and a filter that rejects most
    // others sooner. Then a filter on the hash of the whole key.
    std::pmr::vector<int64_t> chosen_lanes;
    std::optional<RuntimeFilter> lanes, hashes;
    bool null_lane = false;
    ScanKeyFilter scan{};
  };

  bool Sample(Context& context, KernelScratch& scratch, std::span<const Column> input,
              uint64_t begin, uint64_t count, Selection selection);
  void Fix(std::span<const Seen> seen);
  Selection Apply(const Test& test, Keys keys, Context& context, KernelScratch& scratch,
                  std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection) const;

  std::pmr::memory_resource* resource_;
  std::pmr::vector<std::shared_ptr<const BoundExpr>> keys_, output_keys_;
  size_t groups_;
  // The key tested on its own before the whole key is hashed, or SIZE_MAX.
  size_t lane_key_ = SIZE_MAX;
  size_t scan_column_ = SIZE_MAX;
  std::pmr::vector<Context> contexts_;
  RuntimeFilter accept_all_;
  ScanKeyFilter open_{};
  std::atomic<const Test*> test_{nullptr};
};

}  // namespace quixote::detail
