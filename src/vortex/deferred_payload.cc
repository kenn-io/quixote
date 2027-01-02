// SPDX-License-Identifier: MIT
#include "vortex/deferred_payload.h"

#include <algorithm>
#include <bit>

#include "scan_predicate.h"
#include "simd_filter.h"

namespace quixote::detail::vortex {
// A positive search can spare another wide column. A lone search already
// benefits from ordinary pushdown. Preserve predicate order and keep the
// remaining expressions in the original residual slots.
bool DeferredPayload::SplitSearch(const BoundPlan& residual, std::span<const size_t> filter_positions) {
  const auto& terms = residual.predicates;
  if (terms.size() < 2) return false;
  const auto first = StringPredicate::Bind(*terms.front());
  if (!first || !first->search || first->negate) return false;
  if (!std::ranges::any_of(std::span(terms).subspan(1), [&](const auto& term) {
        const auto other = StringPredicate::Bind(*term);
        return other && other->search && other->column != first->column;
      })) return false;
  early.push_back(filter_positions[first->column]);
  search.predicates.push_back(terms.front());
  PruneInput(search);
  remaining.predicates.assign(terms.begin() + 1, terms.end());
  return true;
}

void DeferredPayload::Split(std::span<const std::string> names) {
  std::ranges::sort(early);
  early.erase(std::unique(early.begin(), early.end()), early.end());
  for (size_t i = 0; i < names.size(); ++i) {
    if (std::ranges::find(early, i) == early.end()) {
      late_names.push_back(names[i]);
      late.push_back(i);
    } else {
      early_names.push_back(names[i]);
    }
  }
}

uint64_t DeferredRows::Slice(const DeferredPayload& plan, uint64_t delivered, std::span<const Column> payload,
                             uint64_t offset, uint64_t rows, std::span<Column> slice) {
  if (delivered >= size() || rows > size() - delivered || payload.size() != plan.late.size())
    throw EngineError(ErrorCode::Internal, "unexpected Vortex payload size");
  if (delivered == ends[run]) ++run;
  const auto begin = run ? ends[run - 1] : 0;
  for (size_t i = 0; i < plan.early.size(); ++i) {
    auto& key = slice[plan.early[i]];
    key = columns[run * plan.early.size() + i];
    key.offset += delivered - begin;
  }
  for (size_t i = 0; i < payload.size(); ++i) {
    auto& value = slice[plan.late[i]];
    value = payload[i];
    value.offset += offset;
  }
  return std::min(rows, ends[run] - delivered);
}

// Project the exact pushed expression as a Boolean column. Filtering the
// scan itself would lose the file positions needed by both subsequent takes.
bool PredicatePositions(QueryState& query, const std::shared_ptr<BudgetState>& budget, const SessionHandle& session,
                        const FileSource& source, const vx_expression* predicate, uint64_t begin, uint64_t end,
                        std::pmr::vector<uint64_t>& out) {
  vx_scan_options options{};
  options.projection = predicate;
  options.row_range_begin = begin;
  options.row_range_end = end;
  options.ordered = true;
  auto partition = source.Scan(options);
  if (!partition) {
    RunVortexTasks(session.get());
    return true;
  }
  ErrorSlot error;
  while (partition) {
    if (query.IsTerminal()) return false;
    ArrayHandle array(vx_partition_next(partition.get(), error.out()));
    error.Check("read Vortex filter", ErrorCode::IO);
    if (!array) break;
    auto canonical = [&](const vx_array* a) {
      ArrayHandle result(vx_array_canonicalize(session.get(), a, error.out()));
      error.Check("decode Vortex filter", ErrorCode::IO);
      return result;
    };
    const auto bits = canonical(array.get());
    const auto values = vx_array_data_ptr_bool(bits.get(), error.out());
    error.Check("get Vortex filter bits", ErrorCode::IO);
    if (values.elements > end - begin) throw EngineError(ErrorCode::Internal, "long Vortex filter");
    vx_validity validity{};
    vx_array_get_validity(bits.get(), &validity, error.out());
    ArrayHandle valid(validity.array);
    error.Check("get Vortex filter validity", ErrorCode::IO);
    vx_bool_view mask{};
    if (valid) {
      valid = canonical(valid.get());
      mask = vx_array_data_ptr_bool(valid.get(), error.out());
      error.Check("get Vortex validity bits", ErrorCode::IO);
      if (mask.elements != values.elements) throw EngineError(ErrorCode::Internal, "invalid Vortex validity length");
    }
    HeldCharge charge;
    charge.Charge(budget, vx_bool_view_words(values) + vx_bool_view_words(mask));
    if (validity.type != VX_VALIDITY_ALL_INVALID) {
      for (uint64_t i = 0; i < values.elements; i += 64) {
        const unsigned n = std::min<uint64_t>(64, values.elements - i);
        auto word = ValidityMask(values.ptr, values.bit_offset + i, n) & (UINT64_MAX >> (64 - n));
        if (mask.ptr) word &= ValidityMask(mask.ptr, mask.bit_offset + i, n);
        while (word) {
          out.push_back(begin + i + std::countr_zero(word));
          word &= word - 1;
        }
      }
    }
    begin += values.elements;
  }
  if (begin != end) throw EngineError(ErrorCode::Internal, "short Vortex filter");
  return true;
}
}  // namespace quixote::detail::vortex
