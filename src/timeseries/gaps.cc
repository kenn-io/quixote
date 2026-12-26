// SPDX-License-Identifier: MIT
#include "gaps.h"
#include <algorithm>
#include <array>
#include "../vendor/arrow/bit_util.h"
#include "../list_unnest.h"
#include "../nested.h"
#include "../temporal.h"
#include "../window_frame.h"
#include "series_index.h"

namespace quixote::detail {
namespace {
// More rows than this for one gap are a wrong time or a wrong step.
constexpr uint64_t kMostRows = uint64_t{1} << 31;

std::string TextAt(const Schema& schema, std::span<const Column> columns, size_t column, uint64_t row,
                   const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource) {
  const auto& field = schema.fields[column];
  try {
    const auto plan = BindSelect(BindInput({{field}, {}}), {Col(field.name).Cast(Type::Utf8)});
    KernelScratch scratch(resource);
    const auto text = Project(budget, resource, scratch, plan, columns.subspan(column, 1), row, 1, {});
    const auto cell = CellAt(Type::Utf8, Columns(text)[0], 0);
    return cell.valid ? std::string(cell.text) : "null";
  } catch (const EngineError&) {
    return "a " + field.type.ToString();  // that has no text
  }
}

// A step in the units of the time.
uint64_t BindEvery(const FrameBound& every, const Type& type) {
  if (!every.offset) throw EngineError(ErrorCode::Invalid, "fill_gaps needs the time between two rows");
  WindowFrame both;  // Rounds up as a start, and down as an end.
  both.start = both.end = every;
  const auto edges = BindFrame(both, {&type, 1});
  if (edges->start.months || edges->end.months)
    throw EngineError(ErrorCode::Invalid, "the time between two rows of fill_gaps must have a fixed length, not months");
  if (edges->start.distance != edges->end.distance)
    throw EngineError(ErrorCode::Invalid, "the time between two rows of fill_gaps is not a whole number of units of " + type.ToString());
  if (edges->end.distance <= 0) throw EngineError(ErrorCode::Invalid, "the time between two rows of fill_gaps must be positive");
  return static_cast<uint64_t>(std::min(edges->end.distance, Int128{UINT64_MAX}));
}

// Whether two times are at most so far apart.
Expr IsWithin(const Expr& time, const Expr& since, const FrameBound& within, const Type& type) {
  WindowFrame both;
  both.start = both.end = within;
  const auto edge = BindFrame(both, {&type, 1})->end;
  if (edge.months) throw EngineError(ErrorCode::Invalid, "the longest time to carry a value must have a fixed length, not months");
  if (edge.distance < 0) throw EngineError(ErrorCode::Invalid, "the longest time to carry a value cannot be negative");
  const auto most = [&](Int128 distance) { return Lit(static_cast<int64_t>(std::min(distance, Int128{INT64_MAX}))); };
  if (type.integer_bits()) {
    const auto wide = Type::Decimal128(38, 0);  // Two integers can lie further apart than an integer holds.
    return time.Cast(wide).Subtract(since.Cast(wide)).LessEqual(most(edge.distance).Cast(wide));
  }
  // An interval is a whole number of microseconds, and so is the distance of two times on one grid.
  const auto per_day = type.is_time() ? 86'400 * TicksPerSecond(type.unit()) : TicksPerDay(type);
  constexpr Int128 kMicros = 86'400'000'000;
  const auto micros = kMicros >= per_day ? std::min(edge.distance, Int128{INT64_MAX}) * (kMicros / per_day) : edge.distance / (per_day / kMicros);
  return time.DateDiff("microsecond", since).LessEqual(most(micros));
}

[[noreturn]] void ThrowGap(const Gap& gap, const Schema& schema, std::span<const Column> columns, uint64_t row,
                           uint64_t distance, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource) {
  const auto text = [&](size_t column) { return TextAt(schema, columns, column, row, budget, resource); };
  std::string message = "fill_gaps: from " + text(gap.time) + " to " + text(gap.next);
  for (size_t i = 0; i < gap.series.size(); ++i)
    message += (i ? ", " : " of ") + schema.fields[gap.series[i]].name + " = " + text(gap.series[i]);
  if (distance % gap.every) throw EngineError(ErrorCode::Invalid, message + " is not a whole number of steps");
  throw EngineError(ErrorCode::ResourceLimit, message + " are " + std::to_string(distance / gap.every) + " steps, more than " +
                                              std::to_string(kMostRows));
}
}  // namespace

void CountGapRows(const Gap& gap, const Schema& schema, std::span<const Column> columns, uint64_t begin,
                  std::span<uint64_t> counts, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource) {
  const auto &time = columns[gap.time], &next = columns[gap.next];
  const auto& type = schema.fields[gap.time].type;
  const auto bits_of = [](const Column& column) {
    return column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  };
  const auto *valid = bits_of(time), *next_valid = bits_of(next);
  std::array<int64_t, 1024> from, to;
  for (size_t done = 0; done < counts.size();) {
    const auto n = std::min(from.size(), counts.size() - done);
    const auto first = begin + done;
    ReadTimes(type, time, first, std::span(from).first(n));
    ReadTimes(type, next, first, std::span(to).first(n));
    for (size_t i = 0; i < n; ++i) {
      auto& count = counts[done + i];
      count = 1;
      const auto row = first + i;
      const auto distance = static_cast<uint64_t>(to[i]) - static_cast<uint64_t>(from[i]);
      // In most series most rows are there.
      if (distance == gap.every || to[i] <= from[i] || (valid && !bits::GetBit(valid, time.offset + row)) ||
          (next_valid && !bits::GetBit(next_valid, next.offset + row)))
        continue;
      count = distance / gap.every;
      if (count * gap.every != distance || count > kMostRows) ThrowGap(gap, schema, columns, row, distance, budget, resource);
    }
    done += n;
  }
}

BoundPlan BindFillGaps(const BoundPlan& input, const std::string& time, const std::vector<std::string>& series,
                       const FrameBound& every, const GapOptions& options) {
  const auto& fields = input.schema.fields;
  enum class Fill : uint8_t { Null, Series, Time, Carry, Zero };
  std::vector<Fill> fills(fields.size(), Fill::Null);
  const auto use = [&](const std::string& name, Fill fill) {
    const auto found = std::ranges::find(fields, name, &Field::name);
    if (found == fields.end()) throw EngineError(ErrorCode::Invalid, "unknown column: " + name);
    const auto i = static_cast<size_t>(found - fields.begin());
    if (fills[i] != Fill::Null) throw EngineError(ErrorCode::Invalid, "fill_gaps names column '" + name + "' twice");
    fills[i] = fill;
    return i;
  };
  const auto time_column = use(time, Fill::Time);
  const auto& type = fields[time_column].type;
  CheckSeriesTypes(input.schema, {{}, time_column});
  Gap gap{time_column, 0, BindEvery(every, type), {}};
  for (const auto& name : series) gap.series.push_back(use(name, Fill::Series));
  for (const auto& name : options.carry) use(name, Fill::Carry);
  for (const auto& name : options.zero) {
    const auto& zero = fields[use(name, Fill::Zero)].type;
    if (!zero.integer_bits() && !zero.is_floating() && zero.id() != TypeId::Decimal128)
      throw EngineError(ErrorCode::Type, "fill_gaps can fill only numbers with zero, but column '" + name + "' is " + zero.ToString());
  }

  // Names that no column of the input has.
  const auto inside = [&](std::string name) {
    while (std::ranges::find(fields, name, &Field::name) != fields.end()) name += '_';
    return name;
  };
  const auto next = inside("next " + time), place = inside("place");
  const auto carried = [&](size_t i) { return inside("last " + std::to_string(i)); };
  const auto since = [&](size_t i) { return inside("time of last " + std::to_string(i)); };
  std::vector<Expr> functions{Col(time).Lead().Alias(next)};
  for (size_t i = 0; i < fields.size(); ++i) {
    if (fills[i] != Fill::Carry) continue;
    const auto value = Col(fields[i].name);
    // Without nulls the last value is that of the row.
    if (fields[i].nullable) functions.push_back(value.LastValue(true).Alias(carried(i)));
    if (options.within.offset)
      functions.push_back(IfElse(value.IsNotNull(), Col(time), LitNull(type)).LastValue(true).Alias(since(i)));
  }
  WindowFrame so_far{WindowFrame::Unit::Rows, {}, 0};
  auto plan = BindWindow(input, series, {{time}}, functions, so_far);
  gap.next = static_cast<size_t>(std::ranges::find(plan.schema.fields, next, &Field::name) - plan.schema.fields.begin());
  plan = BindGap(plan, std::move(gap), place);

  const auto own = Col(place).Equal(Lit(int64_t{1}));
  std::vector<Expr> outputs;
  for (size_t i = 0; i < fields.size(); ++i) {
    const auto& field = fields[i];
    const auto value = Col(field.name);
    switch (fills[i]) {
      case Fill::Series: case Fill::Time: outputs.push_back(value); break;
      case Fill::Null: outputs.push_back(IfElse(own, value, LitNull(field.type)).Alias(field.name)); break;
      case Fill::Zero: outputs.push_back(IfElse(own, value, Lit(int64_t{0}).Cast(field.type)).Alias(field.name)); break;
      case Fill::Carry: {
        auto last = field.nullable ? Col(carried(i)) : value;
        if (options.within.offset) last = IfElse(IsWithin(Col(time), Col(since(i)), options.within, type), last, LitNull(field.type));
        else if (!field.nullable) { outputs.push_back(value); break; }
        outputs.push_back(IfElse(own, value, last).Alias(field.name));
      }
    }
  }
  plan = BindSelect(plan, outputs);
  for (size_t i = 0; i < fields.size(); ++i) plan.schema.fields[i].metadata = fields[i].metadata;
  return plan;
}
}  // namespace quixote::detail
