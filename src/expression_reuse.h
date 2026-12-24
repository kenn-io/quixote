// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <limits>
#include <memory>
#include <memory_resource>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "kernels_ext.h"
#include "memory.h"

namespace quixote::detail {
// Two outputs of a stage can contain the same part, as max(r) and min(r) do where r is computed by
// a subquery, and so can one expression. Parts that repeat are found when the stage is made, and
// each thread then computes such a part once for each batch and keeps the result until its last use.
//
// Nothing is computed that would not be computed otherwise, and a kept result carries the errors of
// its rows as any other does. So every row and every error stay the same.
//
// A filter and the outputs of its stage share nothing, because the outputs see only the rows that
// pass the filter.
class RepeatedParts {
 public:
  // Nothing if no part repeats that is worth keeping.
  static std::unique_ptr<const RepeatedParts> Find(const BoundPlan& plan);

  // The ids of the parts that repeat in expressions which are evaluated for the same rows, and how
  // often each is read. A reader that is kept itself reads once.
  using Reads = std::vector<std::pair<uint32_t, uint32_t>>;
  static constexpr uint32_t kNone = std::numeric_limits<uint32_t>::max();

  uint32_t IdOf(const BoundExpr& e) const {
    const auto known = ids_.find(&e);
    return known == ids_.end() ? kNone : known->second;
  }
  size_t size() const noexcept { return count_; }
  // Whether this, which belongs to a key or a value of the plan, is or has such a part.
  bool In(const BoundExpr& e) const { return with_parts_.contains(&e); }
  // The keys and values of the plan.
  const Reads& outputs() const noexcept { return outputs_; }
  // Nothing if no part repeats inside this predicate of the plan.
  const Reads* Predicate(const BoundExpr& e) const {
    const auto known = predicates_.find(&e);
    return known == predicates_.end() ? nullptr : &known->second;
  }

 private:
  std::unordered_map<const BoundExpr*, uint32_t> ids_;
  Reads outputs_;
  std::unordered_map<const BoundExpr*, Reads> predicates_;
  std::unordered_set<const BoundExpr*> with_parts_;
  size_t count_ = 0;
  // An address stands for its expression only while that lives.
  std::vector<std::shared_ptr<const BoundExpr>> alive_;
};

// The most bytes of results that a thread keeps. All threads together take a 32nd of the limit at most, so that
// a query which fits without this needs little more. A tight limit has room for less than one result.
inline uint64_t KeptResultBytes(uint64_t limit, size_t contexts) { return limit / contexts / 32; }

// The kept results of one thread. They are only valid inside a ReuseScope. `parts` must outlive them.
class KeptResults {
 public:
  struct Rows {
    uint64_t begin, count;
    const uint32_t* selected;
    size_t selected_count;
    bool filtered, narrow_decimals;
    Rows(uint64_t begin, uint64_t count, const Selection& selection, bool narrow_decimals)
        : begin(begin), count(count), selected(selection ? selection->data() : nullptr),
          selected_count(selection ? selection->size() : 0), filtered(selection.has_value()),
          narrow_decimals(narrow_decimals) {}
    bool operator==(const Rows&) const = default;
  };
  KeptResults(const RepeatedParts& parts, std::pmr::memory_resource* resource, std::shared_ptr<const BudgetState> budget,
              uint64_t most_bytes);

  // Lets one of `contexts` threads keep results. It is no part of the step that takes a batch,
  // because the compiler made that slower for all queries when it was.
  static void Attach(KernelScratch& scratch, const RepeatedParts& parts, std::pmr::memory_resource* resource,
                     const std::shared_ptr<BudgetState>& budget, size_t contexts);

  const RepeatedParts& parts() const noexcept { return parts_; }
  // Whether a result for so many rows could be kept now. If not, everything must be evaluated as it is without kept
  // results: to compute a whole batch at once, only so that a part of it can be kept, takes memory for nothing. A
  // decimal or a text takes 16 bytes.
  bool HasRoom(uint64_t rows) const noexcept { return rows * sizeof(Int128) <= most_bytes_ && !MemoryIsShort(); }
  // Whether a result of `e` is there for exactly these rows, or will be read again after this one.
  // Returns its id or kNone. Every evaluation comes here, so this is also where kept results make room for the rest
  // of the query.
  uint32_t Repeats(const BoundExpr& e, const Rows& rows) {
    if (!pool_.empty() && MemoryIsShort()) Release();
    if (!reads_ || rows != rows_) return RepeatedParts::kNone;
    const auto id = parts_.IdOf(e);
    if (id == RepeatedParts::kNone) return id;
    return entries_[id].held || (entries_[id].left > 1 && HasRoom(rows.count)) ? id : RepeatedParts::kNone;
  }
  // The kept result, or that of `compute`, which uses the scratch as any evaluation does.
  template <class Compute>
  Vector Get(KernelScratch& scratch, uint32_t id, Compute compute) {
    auto& entry = entries_[id];
    if (!entry.held) {
      const auto first = scratch.next;
      LendBuffers(scratch);
      auto result = compute();
      if (!Keep(scratch, first, entry)) return result;
      entry.result = result;
    }
    return Read(scratch, entry);
  }

  void Begin(const RepeatedParts::Reads& reads, const Rows& rows);
  // Afterwards every part is computed anew.
  void End() noexcept;
  // Between two batches, buffers stay for the next one only if they are small beside the limit: whatever comes
  // next can need the memory, and the first evaluation of a batch may take all of it at once.
  void Trim(KernelScratch& scratch) noexcept;

 private:
  // The slots of the scratch that a result lies in.
  struct Held {
    explicit Held(std::pmr::memory_resource* resource) : slots(resource) {}
    void Swap(KernelScratch& scratch, size_t first, size_t count);
    std::pmr::vector<KernelScratch::Slot> slots;
    uint64_t bytes = 0;
  };
  struct Entry {
    std::shared_ptr<Held> held;
    Vector result;
    uint32_t left = 0;  // Reads to come.
  };
  static constexpr size_t kMostResults = 256;  // Every new one looks through all.
  // Lets the next evaluation write into the buffers of a result that is no longer used.
  void LendBuffers(KernelScratch& scratch);
  bool Keep(KernelScratch& scratch, size_t first, Entry& entry);
  // Whether the rest of the query uses so much that this should add nothing.
  bool MemoryIsShort() const noexcept { return budget_->used.load(std::memory_order_relaxed) > budget_->limit / 2; }
  std::shared_ptr<Held>* Unused() {
    const auto held = std::ranges::find_if(pool_, [](const auto& h) { return h.use_count() == 1; });
    return held == pool_.end() ? nullptr : &*held;
  }
  void DropUnused() { std::erase_if(pool_, [](const auto& held) { return held.use_count() == 1; }); }
  // Gives up all results. One that is being read stays until its reader is done.
  void Release();
  Vector Read(KernelScratch& scratch, Entry& entry);

  const RepeatedParts& parts_;
  std::pmr::memory_resource* const resource_;
  const std::shared_ptr<const BudgetState> budget_;
  const uint64_t most_bytes_;
  std::vector<Entry> entries_;
  std::vector<std::shared_ptr<Held>> pool_;
  const RepeatedParts::Reads* reads_ = nullptr;  // Nothing outside a ReuseScope.
  Rows rows_{0, 0, {}, false};
};

// Surrounds the evaluation of expressions for one set of rows. Without it nothing is kept.
class ReuseScope {
 public:
  ReuseScope(KernelScratch& scratch, const RepeatedParts::Reads* reads, uint64_t begin, uint64_t count,
             const Selection& selection, bool narrow_decimals = false)
      : scratch_(scratch), results_(scratch.reuse && reads && !reads->empty() ? scratch.reuse.get() : nullptr) {
    if (results_) results_->Begin(*reads, {begin, count, selection, narrow_decimals});
  }
  ~ReuseScope() {
    if (!results_) return;
    results_->End();
    results_->Trim(scratch_);
  }
  ReuseScope(const ReuseScope&) = delete;
  ReuseScope& operator=(const ReuseScope&) = delete;

  static const RepeatedParts::Reads* Outputs(const KernelScratch& scratch) {
    return scratch.reuse ? &scratch.reuse->parts().outputs() : nullptr;
  }
  static const RepeatedParts::Reads* Predicate(const KernelScratch& scratch, const BoundExpr& e) {
    return scratch.reuse ? scratch.reuse->parts().Predicate(e) : nullptr;
  }

 private:
  KernelScratch& scratch_;
  KeptResults* const results_;
};
}  // namespace quixote::detail
