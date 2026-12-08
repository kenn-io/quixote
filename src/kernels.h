// SPDX-License-Identifier: MIT
#pragma once
#include <forward_list>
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
// Map nodes keep the reverse index's pointers stable across insertions.
// Each key keeps its hash. The map then walks a bucket and grows without
// hashing stored bytes again, and a merge or partition reuses the hash.
// Append stores a key without looking it up, so the pool may then hold equal
// keys under different IDs. Only a state that appends groups uses it; see
// GroupState::AllowAppending.
class StringPool {
  struct Key {
    std::pmr::string text;
    size_t hash;
  };
  struct Probe {
    std::string_view text;
    size_t hash;
  };
  struct Hash {
    using is_transparent = void;
    size_t operator()(const Key& key) const noexcept { return key.hash; }
    size_t operator()(const Probe& probe) const noexcept { return probe.hash; }
  };
  struct Equal {
    using is_transparent = void;
    bool operator()(const Key& a, const Key& b) const noexcept { return a.hash == b.hash && a.text == b.text; }
    bool operator()(const Probe& a, const Key& b) const noexcept { return a.hash == b.hash && a.text == b.text; }
    bool operator()(const Key& a, const Probe& b) const noexcept { return a.hash == b.hash && a.text == b.text; }
  };
 public:
  StringPool(std::pmr::memory_resource* key_storage, std::pmr::memory_resource* resource)
      : ids_(key_storage), appended_(key_storage), strings_(resource) {}
  int64_t Intern(std::string_view text) { return Intern(text, HashText(text)); }
  // `hash` is HashText(text), already computed by the caller.
  int64_t Intern(std::string_view text, size_t hash) {
    auto found = ids_.find(Probe{text, hash});
    if (found != ids_.end()) return found->second;
    auto id = strings_.size();
    auto entry = ids_.emplace(Key{std::pmr::string(text, ids_.get_allocator().resource()), hash}, id).first;
    strings_.push_back(&entry->first);
    return id;
  }
  int64_t Append(std::string_view text, size_t hash) {
    auto id = strings_.size();
    auto& key = appended_.emplace_front(Key{std::pmr::string(text, ids_.get_allocator().resource()), hash});
    strings_.push_back(&key);
    return id;
  }
  int64_t Intern(const StringPool& other, size_t id) { return Intern(other.Get(id), other.HashOf(id)); }
  std::string_view Get(size_t id) const { return strings_[id]->text; }
  size_t size() const { return strings_.size(); }
  size_t HashOf(size_t id) const { return strings_[id]->hash; }
 private:
  std::pmr::unordered_map<Key, int64_t, Hash, Equal> ids_;
  std::pmr::forward_list<Key> appended_;
  std::pmr::vector<const Key*> strings_;
};
struct Moments { double mean, m2; };
// A nonempty string or statistical accumulator indexes its own arena in sum.
// Ordinary sums and counts keep their two-word group layout.
struct AggregateStorage {
  explicit AggregateStorage(std::pmr::memory_resource* resource) : strings(resource), moments(resource) {}
  std::pmr::vector<std::pmr::string> strings;
  std::pmr::vector<Moments> moments;
};

// ANY_VALUE never changes the string it keeps, so groups that keep the same
// text can share one. Each column has a table of the strings it has kept, as
// one more than their index in the storage. A column with more kinds than the
// table may hold has little to share: its table is dropped and each further
// text is stored without a lookup. The tables belong to one storage and must
// be replaced whenever it is.
struct KeptStrings {
  explicit KeptStrings(std::pmr::memory_resource* resource) : columns(resource) {}
  struct Column {
    const void* id;
    std::pmr::vector<uint32_t> slots;
    uint32_t kinds = 0;
  };
  std::pmr::vector<Column> columns;
  // The index in `strings` of a string equal to `text`, added if the column
  // has none on record. `column` tells one aggregate's strings from another's.
  size_t Keep(std::pmr::vector<std::pmr::string>& strings, std::string_view text, const void* column);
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
