// SPDX-License-Identifier: MIT
#pragma once
#include <memory_resource>
#include <optional>
#include <unordered_map>
#include <vector>
#include "expression.h"
#include "batch.h"
#include "memory.h"
#include "text_hash.h"

namespace quixote::detail {
// Invocation-local views never escape this context-owned, budgeted scratch.
// Slots form a stack: a parent reclaims its children's slots after evaluation.
// Map nodes keep the reverse index's views stable across insertions.
class StringPool {
  struct Hash {
    using is_transparent = void;
    size_t operator()(std::string_view text) const noexcept { return HashText(text); }
  };
 public:
  StringPool(std::pmr::memory_resource* key_storage, std::pmr::memory_resource* resource)
      : ids_(key_storage), strings_(resource) {}
  int64_t Intern(std::string_view text) {
    auto found = ids_.find(text);
    if (found != ids_.end()) return found->second;
    auto id = strings_.size();
    auto entry = ids_.emplace(std::pmr::string(text, ids_.get_allocator().resource()), id).first;
    strings_.push_back(entry->first);
    return id;
  }
  std::string_view Get(size_t id) const { return strings_[id]; }
 private:
  std::pmr::unordered_map<std::pmr::string, int64_t, Hash, std::equal_to<>> ids_;
  std::pmr::vector<std::string_view> strings_;
};
struct Moments { double mean, m2; };
// A nonempty string or statistical accumulator indexes its own arena in sum.
// Ordinary sums and counts keep their two-word group layout.
struct AggregateStorage {
  explicit AggregateStorage(std::pmr::memory_resource* resource) : strings(resource), moments(resource) {}
  std::pmr::vector<std::pmr::string> strings;
  std::pmr::vector<Moments> moments;
};

struct NestedScratch;
struct KernelScratch {
  explicit KernelScratch(std::pmr::memory_resource* resource) : slots(resource), aggregate_storage(resource) {}
  struct Slot {
    explicit Slot(std::pmr::memory_resource* resource)
        : values(resource), decimals(resource), strings(resource), owned_strings(resource), validity(resource), errors(resource) {}
    std::pmr::vector<int64_t> values;
    std::pmr::vector<Int128> decimals;
    std::pmr::vector<std::string_view> strings;
    std::pmr::vector<std::pmr::string> owned_strings;
    std::pmr::vector<uint8_t> validity;
    std::pmr::vector<uint8_t> errors;
    std::shared_ptr<NestedScratch> nested;
  };
  std::pmr::vector<Slot> slots;
  AggregateStorage aggregate_storage;
  std::size_t next = 0;
  std::string_view error_message;
};
struct Accumulator { uint64_t sum = 0, count = 0; };
class GroupState;

struct SelectedPrefix { size_t predicates, rows; };

// Scratch retains initialized storage; only the returned span contains selected rows.
std::span<const uint32_t> SelectRows(KernelScratch& scratch, const BoundPlan& plan,
    std::span<const Column> input,
    uint64_t begin, uint64_t count, std::pmr::vector<uint32_t>& selection,
    ProfileSlot* filter, std::optional<SelectedPrefix> prefix = {});
// nullopt means all rows; an empty selection means no rows.
using Selection = std::optional<std::span<const uint32_t>>;
Column GatherColumn(const std::shared_ptr<QueryBudget>&, const Field&, const Column&,
                    std::span<const uint32_t> selection, bool preserve_storage = false);
Batch Project(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, bool preserve_storage = false,
    std::optional<Column> row_positions = {});
void Accumulate(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> state, std::span<DecimalSum> decimals);
Batch Reduce(const std::shared_ptr<QueryBudget>& budget,
    const BoundPlan& plan, std::span<const Accumulator> state, std::span<const DecimalSum> decimals, const AggregateStorage& aggregate_storage);
Column MarkDistinctRuns(const std::shared_ptr<QueryBudget>&, const Batch&,
                        const std::optional<Batch>& previous, std::span<const BoundPlan::OrderKey> keys);
void AccumulateGroups(KernelScratch&, const BoundPlan&, std::span<const Column>,
    uint64_t begin, uint64_t count, Selection, GroupState&);
Batch ReduceGroups(const std::shared_ptr<QueryBudget>&, BudgetResource*,
    const BoundPlan&, const GroupState&, std::size_t begin, std::size_t count);
}  // namespace quixote::detail
