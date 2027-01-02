// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "batch.h"
#include "scan.h"
#include "shared_subplan.h"

namespace quixote::detail {
// Lets a scan compute functions of a text, such as upper(t) as a key, as columns of its own (ScanPlan::WithEntryValues). If the texts come
// as the numbers of dictionary entries, it does that once for each entry. The steps behind it see a column like any other.
void ReadEntryValues(JoinChild& root, std::vector<SharedProducer>& producers);
// A join can give its scan a condition on such a column, when its other side is there. The scan cannot test it, so the condition reads the text
// again. `plan` is the first stage above the scan.
void ConditionsOnTexts(const ScanPlan& scan, BoundPlan& plan);

// The values of an expression for some entries of a dictionary.
struct EntryResults {
  // One for each of these entries, and one more behind them: that of NULL. Texts are in `texts` instead, as another dictionary.
  Column values;
  std::shared_ptr<const NestedColumns> texts;
  uint64_t entries = 0;
  bool only_null_gives_null = false;
};

// The values for the rows of a column with numbers of entries, as long as nobody has them for all entries. Rows outside of `selection` get any
// value. With `compact` the column has only those inside. An entry that no row has is not computed.
// `of_null` is the value of NULL.
Column ValuesOfUsedEntries(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value, const Column& of_null, const Column& rows,
                           uint64_t count, std::optional<std::span<const uint32_t>> selection, bool compact);
// The same for each row by itself, also of a column without numbers. With a selection, the column has only the rows inside.
Column ValuesOfTexts(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value, const Column& texts, uint8_t offset_width,
                     uint64_t count, std::optional<std::span<const uint32_t>> selection);
// In the first row.
Column ValueOfNull(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value);

// The values for all entries of a dictionary, which all threads use. The first one that finds that they pay computes them. Until they are
// there, the others go on without.
class SharedEntryResults {
 public:
  // All of them in a scan count what they take together, which is a sixteenth of the memory limit at most.
  using Bytes = std::shared_ptr<std::atomic<uint64_t>>;
  explicit SharedEntryResults(Bytes bytes_of_lists) : bytes_of_lists_(std::move(bytes_of_lists)) {}
  ~SharedEntryResults() { bytes_of_lists_->fetch_sub(taken_, std::memory_order_relaxed); }
  SharedEntryResults(const SharedEntryResults&) = delete;
  SharedEntryResults& operator=(const SharedEntryResults&) = delete;
  // Some of the `count` rows that a thread works on want the value, `asked` of them. Of all rows, `all_rows` have this dictionary, `entries`. Null if
  // the values are not there, because too few rows wanted them so far, or too few will, or because there is no memory for them. Then nobody
  // asks again. At most `to_come` rows of the table are left behind these.
  const EntryResults* Get(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, const EntryValue& value, const Column& of_null, const NestedColumns& entries,
                          uint64_t asked, uint64_t count, uint64_t all_rows, uint64_t to_come);
  const EntryResults* Ready() const { return state_.load(std::memory_order_acquire) == State::Ready ? &results_ : nullptr; }

 private:
  enum class State : uint8_t { None, Busy, Ready, Never };
  std::atomic<State> state_{State::None};
  std::atomic<uint64_t> asked_{0}, seen_{0};
  const Bytes bytes_of_lists_;
  uint64_t taken_ = 0;
  EntryResults results_;
};
Column ValuesOfRows(const std::shared_ptr<QueryBudget>& budget, const EntryValue& value, const EntryResults& results, const Column& rows, uint64_t count);

// How many values were computed for entries, and how often for all entries of a dictionary. For tests.
struct EntryValueCounts {
  std::atomic<uint64_t> values{0}, lists{0};
};
EntryValueCounts& CountsOfEntryValues();
}  // namespace quixote::detail
