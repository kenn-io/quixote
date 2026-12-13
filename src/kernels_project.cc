// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "nested.h"
#include "kernels_output.h"
#include "profile.h"
#include "range_selection.h"

namespace quixote::detail {
namespace {
// A comparison of two columns or literals of one type, or of two decimals of
// any scales, a membership or null test on a column, and a Boolean column
// cannot fail.
bool CannotFail(const BoundExpr& e) {
  auto operand = [](const BoundExpr& x) { return x.op == Op::Column || x.op == Op::Literal; };
  auto decimal = [](const BoundExpr& x) { return x.type.id() == TypeId::Decimal128; };
  switch (e.op) {
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual:
      return operand(*e.left) && operand(*e.right) && !e.left->type.is_nested() &&
             (e.left->type == e.right->type || (decimal(*e.left) && decimal(*e.right)));
    case Op::IsIn: case Op::IsNull: case Op::IsNotNull:
      return e.left->op == Op::Column && !e.left->type.is_nested();
    case Op::Column:
      return e.type == Type::Boolean;
    default:
      return false;
  }
}

// An AND or OR whose every leaf cannot fail may be decided arm by arm: no row
// that one arm has decided has an error to report from the other. Any other
// boolean expression is evaluated whole, on its original input, so that a
// failure in either arm is still raised.
bool DecidedByArm(const BoundExpr& e) {
  if (e.op == Op::And || e.op == Op::Or) return DecidedByArm(*e.left) && DecidedByArm(*e.right);
  return CannotFail(e);
}

// Narrows `rows[0, active)`, ascending row numbers, to those where `predicate`
// is true, in place, and returns how many remain. With `all` the input is
// every row of the batch: `rows` holds nothing yet and `active` is `count`.
uint64_t Narrow(KernelScratch& scratch, const BoundExpr& predicate, std::span<const Column> input,
                uint64_t begin, uint64_t count, uint32_t* rows, uint64_t active, bool all) {
  if (auto matched = SelectColumnPairs(predicate, input, begin, count, std::span(rows, active), all)) return *matched;
  if (predicate.op == Op::Equal || predicate.op == Op::NotEqual) {
    auto* field = predicate.left.get();
    auto* literal = predicate.right.get();
    if (field->op == Op::Literal) std::swap(field, literal);
    // Same-type integer equality compares the stored bits directly. Compact
    // the row numbers in place without building a Boolean expression vector.
    if (field->op == Op::Column && literal->op == Op::Literal && field->type == literal->type) {
      const auto select = [&]<class T>() {
        const auto column = ColumnVector(field->type, input[field->column], begin);
        const auto value = static_cast<T>(literal->value);
        const bool equal = predicate.op == Op::Equal;
        uint64_t selected = 0;
        for (uint64_t j = 0; j < active; ++j) {
          const auto row = all ? static_cast<uint32_t>(j) : rows[j];
          rows[selected] = row;
          selected += IsValid(column, row) && ((LoadLane<T>(column, row) == value) == equal);
        }
        return selected;
      };
      switch (field->type.integer_bits()) {
        case 8: return select.template operator()<uint8_t>();
        case 16: return select.template operator()<uint16_t>();
        case 32: return select.template operator()<uint32_t>();
      }
    }
    // Equality with an empty string needs only the two offsets and validity.
    if (field->op == Op::Column && field->type.has_byte_offsets() &&
        literal->op == Op::Literal && literal->text.empty()) {
      const auto& column = input[field->column];
      const auto* offsets = column.offsets.data();
      const auto* validity = column.validity.size() ?
          reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      const auto width = column.offset_width;
      const bool want_empty = predicate.op == Op::Equal;
      uint64_t selected = 0;
      for (uint64_t j = 0; j < active; ++j) {
        const auto row = all ? static_cast<uint32_t>(j) : rows[j];
        const auto i = column.offset + begin + row;
        rows[selected] = row;
        if (validity && !bits::GetBit(validity, i)) continue;
        const bool empty = StringOffset(offsets, i, width) == StringOffset(offsets, i + 1, width);
        selected += empty == want_empty;
      }
      return selected;
    }
  }
  if (all && (predicate.op == Op::Less || predicate.op == Op::Equal) &&
      predicate.left->op == Op::Column && predicate.left->type == Type::Int64 &&
      predicate.right->op == Op::Literal) {
    const auto& column = input[predicate.left->column];
    const auto* data = column.values.data() + (column.offset + begin) * 8;
    return SelectInt64(data, count, predicate.right->value, predicate.op == Op::Less,
                       reinterpret_cast<std::byte*>(rows), column.validity.size() ?
                           reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr,
                       column.offset + begin);
  }
  if (predicate.op == Op::And && DecidedByArm(predicate)) {
    active = Narrow(scratch, *predicate.left, input, begin, count, rows, active, all);
    return active ? Narrow(scratch, *predicate.right, input, begin, count, rows, active, false) : 0;
  }
  if (predicate.op == Op::Or && DecidedByArm(predicate)) {
    // The expression evaluator reads every operand of a boolean node for
    // every row, one row at a time. Here the left arm narrows a copy of the
    // rows, the right arm narrows the rows the left arm did not keep, and the
    // two ascending results merge. Each leaf runs its typed comparison.
    auto* resource = scratch.slots.get_allocator().resource();
    std::pmr::vector<uint32_t> left(active, resource);
    if (!all) std::copy_n(rows, active, left.data());
    const auto kept = Narrow(scratch, *predicate.left, input, begin, count, left.data(), active, all);
    std::pmr::vector<uint32_t> rest(active - kept, resource);
    uint64_t undecided = 0;
    for (uint64_t i = 0, l = 0; i < active; ++i) {
      const auto row = all ? static_cast<uint32_t>(i) : rows[i];
      if (l < kept && left[l] == row) ++l;
      else rest[undecided++] = row;
    }
    const auto also = undecided
        ? Narrow(scratch, *predicate.right, input, begin, count, rest.data(), undecided, false) : 0;
    std::merge(left.begin(), left.begin() + kept, rest.begin(), rest.begin() + also, rows);
    return kept + also;
  }
  uint64_t selected = 0;
  VisitRows(!all, std::span<const uint32_t>(rows, active), [&](auto index) {
    VisitExpression(scratch, predicate, input, begin, count,
        all ? Selection{} : Selection{std::span<const uint32_t>(rows, active)}, [&](auto get, auto is_valid) {
      for (uint64_t i = 0; i < active; ++i) {
        const auto row = index(i);
        rows[selected] = row;
        selected += is_valid(row) && get(row) != 0;
      }
    });
  });
  return selected;
}
}  // namespace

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
    active = Narrow(scratch, *predicate, input, begin, count, selection.data(), first ? count : active, first);
    if (!active) break;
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
    const auto width = column.value_width;
    OutputColumn output(budget, field, selection.size(), width);
    const auto* validity = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    const auto* values = column.values.data();
    // Fixed widths let each copy compile to one load and store.
    const auto gather = [&]<std::size_t W>() {
      for (std::size_t row = 0; row < selection.size(); ++row) {
        const auto index = column.offset + selection[row];
        const bool valid = !validity || bits::GetBit(validity, index);
        std::byte value[W] = {};
        if (valid) std::memcpy(value, values + index * W, W);
        std::memcpy(output.data + row * W, value, W);
        if (output.valid) bits::SetBitTo(output.valid, row, valid);
      }
    };
    if (width == 8) gather.template operator()<8>();
    else if (width == 4) gather.template operator()<4>();
    else throw EngineError(ErrorCode::Internal, "unsupported private decimal width");
    auto result = output.Finish();
    result.value_width = width;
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
      auto value = Evaluate(scratch, expr, input, begin, count, selection);
      if (const auto row = FirstError(value, {}, count, selection, false))
        ThrowFailure(scratch, expr, input, begin, count, *row);
      columns.push_back(PackCells(budget, expr.type, rows, [&](size_t i) {
        return CellAt(expr.type, value, filtered ? (*selection)[i] : i);
      }));
      continue;
    }
    if (expr.type.has_byte_offsets() && expr.op != Op::Column) {
      scratch.next = 0;
      // MakeStrings checks the cumulative offsets of the selected output.
      // A final offset-width cast can therefore materialize its operand directly.
      const auto& operand =
          expr.op == Op::Cast && !(expr.value & 2) && expr.left->type.has_byte_offsets() ? *expr.left : expr;
      auto value = Evaluate(scratch, operand, input, begin, count, selection);
      if (const auto row = FirstError(value, {}, count, selection, false))
        ThrowFailure(scratch, operand, input, begin, count, *row);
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
