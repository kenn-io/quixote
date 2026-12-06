// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "nested.h"
#include "kernels_output.h"
#include "profile.h"
#include "range_selection.h"

namespace quixote::detail {
std::span<const uint32_t> SelectRows(KernelScratch& scratch, const BoundPlan& plan,
    std::span<const Column> input,
    uint64_t begin, uint64_t count, std::pmr::vector<uint32_t>& selection,
    ProfileSlot* filter, std::optional<SelectedPrefix> prefix) {
  if (plan.predicates.empty() || count == 0) return {};
  ProfileScope filter_scope(filter);
  if (selection.size() < count) {
    // Discard old indices and reserve directly; growth must not double scratch capacity.
    selection.clear();
    selection.reserve(count);
    selection.resize(count);
  }
  uint64_t active = prefix ? prefix->rows : count;
  if (!active) return {};
  bool first = !prefix;
  const auto ranges = first ? BindRanges(plan, input, begin) : FilterRanges{};
  if (ranges.size) {
    active = SelectRanges(ranges.view(), count, reinterpret_cast<std::byte*>(selection.data()));
    if (!active) return {};
    first = false;
  }
  for (const auto& predicate : std::span(plan.predicates).subspan(prefix ? prefix->predicates : ranges.predicates)) {
    if (auto matched = SelectColumnPairs(*predicate, input, begin, count,
                                        std::span(selection).first(active), first)) {
      active = *matched;
      if (!active) break;
      first = false;
      continue;
    }
    uint64_t selected = 0;
    auto* output = selection.data();
    if (first && (predicate->op == Op::Less || predicate->op == Op::Equal) &&
        predicate->left->op == Op::Column && predicate->left->type == Type::Int64 &&
        predicate->right->op == Op::Literal) {
      const auto& column = input[predicate->left->column];
      const auto* data = column.values.data() + (column.offset + begin) * 8;
      selected = SelectInt64(data, count, predicate->right->value, predicate->op == Op::Less,
                             reinterpret_cast<std::byte*>(output), column.validity.size() ?
                                 reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr,
                             column.offset + begin);
      active = selected;
      if (selected == 0) break;
      first = false;
      continue;
    }
    VisitRows(!first, std::span<const uint32_t>(selection.data(), active), [&](auto index) {
      VisitExpression(scratch, *predicate, input, begin, count,
          first ? Selection{} : Selection{std::span<const uint32_t>(selection.data(), active)}, [&](auto get, auto is_valid) {
        for (uint64_t i = 0; i < active; ++i) {
          const auto row = index(i);
          output[selected] = row;
          selected += is_valid(row) && get(row) != 0;
        }
      });
    });
    active = selected;
    if (selected == 0) break;
    first = false;
  }
  return {selection.data(), active};
}

Column GatherColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field,
                    const Column& column, std::span<const uint32_t> selection, bool preserve_storage) {
  if (field.type.is_nested()) return PackCells(budget, field.type, selection.size(), [&](size_t i) {
    return CellAt(field.type, column, selection[i]);
  });
  if (field.type.has_byte_offsets())
    return GatherStrings(budget, column, selection);
  if (selection.empty()) return {};
  if (preserve_storage && column.value_width && field.type.precision() <= 18) {
    OutputColumn output(budget, field, selection.size(), column.value_width);
    const auto* validity = reinterpret_cast<const uint8_t*>(column.validity.data());
    for (std::size_t row = 0; row < selection.size(); ++row) {
      const auto index = column.offset + selection[row];
      const bool valid = !column.validity.size() || bits::GetBit(validity, index);
      auto* value = output.data + row * column.value_width;
      if (valid) std::memcpy(value, column.values.data() + index * column.value_width, column.value_width);
      else std::memset(value, 0, column.value_width);
      if (output.valid) bits::SetBitTo(output.valid, row, valid);
    }
    auto result = output.Finish();
    result.value_width = column.value_width;
    return result;
  }
  OutputColumn output(budget, field, selection.size());
  const auto vector = ColumnVector(field.type, column);
  VisitTypedValues(field.type, vector, [&](auto get) {
    VisitValidity(vector, [&](auto valid) {
      Write(output, field.type, selection.size(),
            [selection](uint64_t row) { return selection[row]; }, get, valid);
    });
  });
  return output.Finish();
}

Batch Project(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, bool preserve_storage,
    std::optional<Column> row_positions) {
  const bool filtered = selection.has_value();
  const auto rows = filtered ? selection->size() : count;
  std::pmr::vector<Column> columns(resource);
  columns.reserve(plan.values.size() + (row_positions.has_value() ? 1 : 0));
  for (std::size_t c = 0; c < plan.values.size(); ++c) {
    const auto& expr = *plan.values[c];
    if (expr.type.is_nested() && expr.op != Op::Column) {
      scratch.next = 0;
      scratch.error_message = {};
      auto value = Evaluate(scratch, expr, input, begin, count, selection);
      if (AnyErrors(value, {}, count, selection, false))
        throw EngineError(ErrorCode::Invalid, !scratch.error_message.empty()
            ? std::string(scratch.error_message) : "nested expression overflow");
      columns.push_back(PackCells(budget, expr.type, rows, [&](size_t i) {
        return CellAt(expr.type, value, filtered ? (*selection)[i] : i);
      }));
      continue;
    }
    if (expr.type.has_byte_offsets() && expr.op != Op::Column) {
      scratch.next = 0;
      scratch.error_message = {};
      // MakeStrings checks the cumulative offsets of the selected output.
      // A final offset-width cast can therefore materialize its operand directly.
      const auto& operand = expr.op == Op::Cast && expr.left->type.has_byte_offsets() ? *expr.left : expr;
      auto value = Evaluate(scratch, operand, input, begin, count, selection);
      if (AnyErrors(value, {}, count, selection, false))
        throw EngineError(ErrorCode::Invalid, !scratch.error_message.empty()
            ? std::string(scratch.error_message) : "string expression operand overflow");
      columns.push_back(MakeStrings(budget, rows, expr.type.offset_width(), [&](size_t i) -> StringValue {
        auto row = filtered ? (*selection)[i] : i;
        return IsValid(value, row) ? ReadString(value, row) : std::nullopt;
      }));
      continue;
    }
    const bool narrow = expr.op == Op::Column && preserve_storage &&
        input[expr.column].value_width && expr.type.precision() <= 18;
    if (expr.op == Op::Column && (!input[expr.column].value_width || narrow)) {
      auto column = input[expr.column];
      column.offset += begin;
      columns.push_back(filtered ? GatherColumn(budget, plan.schema.fields[c], column, *selection, true) :
                                   std::move(column));
    } else {
      OutputColumn output(budget, plan.schema.fields[c], rows);
      VisitRows(filtered, selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitExpression(scratch, expr, input, begin, count, selection, [&](auto get, auto valid) {
          Write(output, plan.schema.fields[c].type, rows, index, get, valid);
        });
      });
      columns.push_back(output.Finish());
    }
  }
  if (row_positions) columns.push_back(std::move(*row_positions));
  return preserve_storage ? MakeSinkBatch(budget, plan.schema, rows, columns) :
                            MakeBatch(budget, plan.schema, rows, columns);
}
}  // namespace quixote::detail
