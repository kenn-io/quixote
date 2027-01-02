// SPDX-License-Identifier: MIT
#include "build_range.h"
#include <algorithm>
#include <array>
#include <limits>
#include <utility>

#include "join_range.h"
#include "kernels.h"
#include "memory.h"
#include "scan_predicate.h"
#include "timeseries/left_first.h"
#include "timeseries/series_index.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
std::shared_ptr<BuildRange> BuildRange::Make(const JoinPlan& join, std::shared_ptr<std::atomic<bool>> gate) {
  if (!FewRows().rows || join.type == JoinType::Left || join.type == JoinType::Full || join.type == JoinType::LeftAnti) return nullptr;
  const auto terms = RangeTerms::Find(join);
  if (!terms) return nullptr;
  // A BETWEEN with an error in one half fails also if the other half is false. So a left row that the other half drops has to come to it.
  const auto fails = [](const RangeTerms::Bound& bound) { return !IsNonThrowingScanExpr(*bound.value) || (bound.shift && !IsNonThrowingScanExpr(*bound.shift)); };
  if (std::ranges::any_of(terms->lower, fails) || std::ranges::any_of(terms->upper, fails) || (terms->reach && fails(*terms->reach))) return nullptr;
  std::shared_ptr<BuildRange> out(new BuildRange(std::move(gate)));
  const auto left_columns = join.left.plan->schema.fields.size();
  // `upper` says that the right value is at least the one of the left row. Returns false if an error in the right value could stay hidden:
  // it counts also for a pair that the other half of a BETWEEN drops. Set() computes those that are added here, and finds it.
  const auto add = [&](const RangeTerms::Term& right, const RangeTerms::Bound& bound, bool upper) {
    const auto& value = bound.value;
    const bool safe = IsNonThrowingScanExpr(*right);
    if (!IsPlainNumber(right->type) || !IsPlainNumber(value->type) || !bound.is_exact()) return safe;
    Int128 shift = 0;
    if (bound.shift) {
      // A whole number, or a length of time in the unit of both times.
      const auto& type = bound.shift->type;
      if (bound.shift->op != Op::Literal || type.is_floating() || type.id() == TypeId::Decimal128) return safe;
      shift = bound.minus ? -Int128{bound.shift->value} : Int128{bound.shift->value};
    }
    auto& values = out->right_.values;
    auto at = std::ranges::find_if(values, [&](const auto& other) { return BoundExprEqual(other, right); });
    if (at == values.end()) {
      values.push_back(right);
      out->right_.schema.fields.push_back({"", right->type, true, {}});
      at = values.end() - 1;
    }
    out->bounds_.push_back({value, static_cast<size_t>(at - values.begin()), upper, -shift});
    return true;
  };
  for (const auto& bound : terms->lower) if (!add(terms->key, bound, true)) return nullptr;
  for (const auto& bound : terms->upper) if (!add(terms->key, bound, false)) return nullptr;
  if (terms->reach && !add(terms->end, *terms->reach, true)) return nullptr;
  if (out->bounds_.empty()) return nullptr;
  for (auto& value : out->right_.values) value = RemapColumns(value, [&](size_t column) { return column - left_columns; });
  for (size_t i = 0; i < out->bounds_.size(); ++i) out->values_->Want(i);
  return out;
}

void BuildRange::AddTo(WaitingConditions& conditions) const {
  std::vector<std::shared_ptr<const BoundExpr>> own;
  for (size_t i = 0; i < bounds_.size(); ++i) {
    const auto& bound = bounds_[i];
    conditions.values.push_back({values_, i});
    auto value = std::make_shared<const BoundExpr>(BoundExpr{Op::Column, bound.left->type, true, WaitingConditions::kFirstValue + conditions.values.size() - 1});
    auto condition = std::make_shared<BoundExpr>(BoundExpr{Op::LessEqual, Type::Boolean, true});
    condition->left = bound.upper ? bound.left : value;
    condition->right = bound.upper ? value : bound.left;
    own.push_back(std::move(condition));
  }
  // They say what the join's own condition does, and a left row comes to that before anything else.
  conditions.exprs.insert(conditions.exprs.begin(), own.begin(), own.end());
}

bool BuildRange::Wants(uint64_t rows) const { return rows <= FewRows().rows; }

void BuildRange::Set(std::span<const Batch> rows, const QueryState& query, const std::shared_ptr<QueryBudget>& budget) {
  struct Ends { int64_t first = INT64_MAX, last = INT64_MIN; };
  std::vector<Ends> ends(right_.values.size());
  try {
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    std::array<int64_t, 1024> numbers;
    for (const auto& batch : rows) {
      if (query.IsTerminal()) return;
      if (!batch.num_rows()) continue;
      const auto values = Project(budget, &resource, scratch, right_, Columns(batch), 0, batch.num_rows(), {});
      for (size_t e = 0; e < ends.size(); ++e) {
        const auto& column = Columns(values)[e];
        const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
        for (uint64_t begin = 0; begin < batch.num_rows(); begin += numbers.size()) {
          const auto some = std::span(numbers).first(std::min<uint64_t>(numbers.size(), batch.num_rows() - begin));
          ReadTimes(right_.schema.fields[e].type, column, begin, some);
          for (size_t i = 0; i < some.size(); ++i)
            if (!valid || bits::GetBit(valid, column.offset + begin + i)) ends[e] = {std::min(ends[e].first, some[i]), std::max(ends[e].last, some[i])};
        }
      }
    }
  } catch (const EngineError&) {
    return;  // Only a pair that needs such a value makes that an error, or there is no memory for this.
  }
  for (size_t i = 0; i < bounds_.size(); ++i) {
    const auto& bound = bounds_[i];
    const auto [first, last] = ends[bound.right];
    values_->SetValue(i, first > last ? NumberOrNull(bound.left->type, {}) : NumberOrNull(bound.left->type, Int128{bound.upper ? last : first} + bound.add));
  }
}
}  // namespace quixote::detail
