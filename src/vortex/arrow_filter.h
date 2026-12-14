// SPDX-License-Identifier: MIT
#pragma once
#include "interchange/foreign.h"
#include "regex_engine.h"
#include "scan.h"
#include "scan_predicate.h"

namespace quixote::detail::vortex {
void ProjectLengths(BoundPlan&, ScanProjection&);

// A borrowed string column. Row numbers include any parent struct offset.
// Source checks the child's own offset, buffer references and unaligned loads.
class ArrowStrings {
 public:
  ArrowStrings(const ArrowSchema&, const ArrowArray&);
  uint64_t bytes() const { return bytes_; }
  Column Lengths(const std::shared_ptr<QueryBudget>&, uint64_t begin, std::span<const uint32_t> rows) const;
  Column Gather(const std::shared_ptr<QueryBudget>&, uint64_t begin, std::span<const uint32_t> rows) const;

 private:
  friend class ArrowMatches;
  int64_t Index(int64_t row) const;
  int64_t ValueIndex(int64_t row) const;
  std::string_view Value(int64_t index) const;

  interop::foreign::Source values_;
  std::optional<interop::foreign::Source> indices_;
  uint64_t bytes_ = 0;
};

// Dictionary results belong to one predicate and one Arrow batch, across
// every slice. Keep SQL unknown distinct from false inside Boolean trees.
class ArrowMatches {
 public:
  ArrowMatches(const ArrowStrings&, StringPredicate, std::pmr::memory_resource*);
  size_t Refine(uint64_t begin, std::span<uint32_t> rows, bool all);
  Column Booleans(const std::shared_ptr<QueryBudget>&, uint64_t begin, size_t rows);

 private:
  enum Result : uint8_t { No, Yes, Unknown };
  Result Match(int64_t index);
  Result Get(int64_t row);
  const ArrowStrings& strings_;
  StringPredicate predicate_;
  std::optional<RegexMatcher> regex_;
  std::pmr::vector<uint64_t> dictionary_;
};

// Owns a Vortex batch while the scan borrows its non-string columns. Only
// selected output rows need an engine string column.
class ArrowFilter {
 public:
  // Exclude raw strings from the struct passed to ordinary Arrow import.
  void Project(ArrowSchema& schema, ArrowArray& array);
  bool empty() const { return strings_.empty(); }
  size_t width() const { return strings_.size(); }
  uint64_t bytes() const { return bytes_; }
  void Slice(std::vector<Column>& out, std::span<const Column> imported, uint64_t begin) const;
  const ArrowStrings* At(size_t position) const {
    return strings_[position].get();
  }
  std::span<const uint32_t> Select(const std::shared_ptr<QueryBudget>&, const BoundPlan&,
      std::span<const size_t> positions, std::vector<Column>& columns, uint64_t begin,
      size_t rows, ScanWork&, std::optional<size_t> active);

 private:
  void Bind(const BoundPlan&, std::span<const size_t> positions, std::pmr::memory_resource*);
  interop::Owned<ArrowArray> original_;
  std::vector<ArrowSchema*> fields_;
  std::vector<ArrowArray*> arrays_;
  std::vector<std::unique_ptr<ArrowStrings>> strings_;
  uint64_t bytes_ = 0;
  std::vector<ArrowMatches> tests_;
  size_t prefix_ = 0;
  BoundPlan residual_;
  std::vector<size_t> materialize_;
};
}  // namespace quixote::detail::vortex
