// SPDX-License-Identifier: MIT
#include "gaps.h"
#include <algorithm>
#include <array>
#include <cstring>
#include "../vendor/arrow/bit_util.h"
#include "../kernels_output.h"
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
  if (edges->end.distance > Int128{UINT64_MAX})
    throw EngineError(ErrorCode::Invalid, "the time between two rows of fill_gaps is longer than any distance of two values of " + type.ToString());
  return static_cast<uint64_t>(edges->end.distance);
}

// Whether two times are at most so far apart.
Expr IsWithin(const Expr& time, const Expr& since, const FrameBound& within, uint64_t every, const Type& type) {
  WindowFrame both;
  both.start = both.end = within;
  const auto edge = BindFrame(both, {&type, 1})->end;
  if (edge.months) throw EngineError(ErrorCode::Invalid, "the longest time to carry a value must have a fixed length, not months");
  if (edge.distance < 0) throw EngineError(ErrorCode::Invalid, "the longest time to carry a value cannot be negative");
  // As numbers in the unit of the type, because another one can overflow. Only a time of day in nanoseconds counts in
  // microseconds, as it has no cast to a number.
  const bool nanos = type.is_time() && type.unit() == TimeUnit::Nano;
  if (nanos && (edge.distance % 1000 || every % 1000))
    throw EngineError(ErrorCode::NotImplemented, "fill_gaps carries values along a time of day only in steps of whole microseconds");
  const auto number = [&](const Expr& value) {
    if (type.integer_bits()) return value;
    if (type.id() == TypeId::Timestamp || type.is_duration()) return value.Cast(Type::Int64);
    if (type == Type::Date32) return value.DateDiff("day", Lit(std::chrono::sys_days{}));
    if (type.is_date()) return value.DateDiff("millisecond", Lit(std::chrono::sys_days{}));
    return value.DateDiff(type.unit() == TimeUnit::Second ? "second" : type.unit() == TimeUnit::Milli ? "millisecond" : "microsecond",
                          LitTicks(0, type));
  };
  const auto wide = Type::Decimal128(38, 0);  // Two numbers of 64 bits can lie further apart than one holds.
  const auto most = LitUInt64(static_cast<uint64_t>(std::min(nanos ? edge.distance / 1000 : edge.distance, Int128{UINT64_MAX})));
  return number(time).Cast(wide).Subtract(number(since).Cast(wide)).LessEqual(most.Cast(wide));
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
// The number of rows that each input row from `begin` on gives, itself included. Throws if the next time is not whole
// steps away.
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

// The times of output rows. Each is that of an input row, and `places` tells how many steps later, from 1 for none.
Column GapTimes(const std::shared_ptr<QueryBudget>& budget, const Field& field, const Column& times, uint64_t every,
                std::span<const uint32_t> rows, std::span<const int64_t> places) {
  OutputColumn out(budget, field, rows.size());
  const auto write = [&]<class T>() {
    const auto* from = times.values.data() + times.offset * sizeof(T);
    for (size_t i = 0; i < rows.size(); ++i) {
      T time;
      std::memcpy(&time, from + rows[i] * sizeof(T), sizeof(T));
      time = static_cast<T>(time + static_cast<uint64_t>(places[i] - 1) * every);
      std::memcpy(out.data + i * sizeof(T), &time, sizeof(T));
    }
  };
  switch (ValueBitWidth(field.type)) {
    case 8: write.template operator()<uint8_t>(); break;
    case 16: write.template operator()<uint16_t>(); break;
    case 32: write.template operator()<uint32_t>(); break;
    default: write.template operator()<uint64_t>();
  }
  if (out.valid) {
    const auto* valid = times.validity.size() ? reinterpret_cast<const uint8_t*>(times.validity.data()) : nullptr;
    for (size_t i = 0; i < rows.size(); ++i)
      if (!valid || bits::GetBit(valid, times.offset + rows[i])) bits::SetBitTo(out.valid, i, true);
  }
  return out.Finish();
}

// A plan step that gives the rows of a gap. The column `position` tells which one each is of its input row, from 1.
BoundPlan BindGap(const BoundPlan& input, Gap gap, const std::string& position) {
  BoundPlan plan;
  plan.schema = input.schema;
  plan.schema.fields.push_back({position, Type::Int64, false, {}});
  auto unnest = std::make_shared<UnnestPlan>();
  for (size_t i = 0; i < input.schema.fields.size(); ++i) unnest->outputs.push_back({i, false});
  unnest->position = true;
  unnest->gap = std::move(gap);
  plan.unnest = std::move(unnest);
  plan.upstream = std::make_shared<BoundPlan>(input);
  auto out = BindInput(plan.schema);
  out.upstream = std::make_shared<BoundPlan>(std::move(plan));
  return out;
}
}  // namespace

uint64_t EndOfGapPart(const Gap& gap, const Schema& schema, const Batch& batch, uint64_t begin, uint64_t most,
                      const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource) {
  // The caller holds a lock, so this does not count all rows. A few of them tell about how many rows the batch gives.
  const auto rest = batch.num_rows() - begin, samples = std::min<uint64_t>(rest, 16);
  uint64_t seen = 0;
  for (uint64_t i = 0, count; i < samples; ++i, seen += count)
    CountGapRows(gap, schema, Columns(batch), begin + i * rest / samples, {&count, 1}, budget, resource);
  return begin + std::min(rest, std::max<uint64_t>(most * samples / std::max<uint64_t>(seen, 1), 1));
}

std::optional<Batch> ExpandGap(const BoundPlan& plan, const Schema& schema, const Batch& batch, UnnestPart& part,
                               uint32_t most_rows, uint64_t most_bytes, const std::shared_ptr<QueryBudget>& budget,
                               BudgetResource* resource) {
  const auto& unnest = *plan.unnest;
  const auto& fields = plan.schema.fields;
  const auto columns = Columns(batch);
  const auto begin = part.row;
  if (!part.counts) {
    part.counts.emplace(part.end - begin, resource);
    part.first = begin;
    CountGapRows(*unnest.gap, schema, columns, begin, *part.counts, budget, resource);
  }
  std::pmr::vector<size_t> wide(resource);  // the columns without a fixed width
  for (const auto& output : unnest.outputs)
    if (const auto& type = schema.fields[output.column].type; type.has_byte_offsets() || type.is_nested()) wide.push_back(output.column);

  // For each output row its input row, counted from `begin`, and which one of that it is, from 1.
  std::pmr::vector<uint32_t> index(resource);
  std::pmr::vector<int64_t> places(resource);
  bool once = !part.element;  // Whether each row goes on once, so that a value needs no copy.
  part.bytes = 0;
  while (part.row < part.end && index.size() < most_rows && part.bytes < most_bytes) {
    const auto rows = (*part.counts)[part.row - part.first];
    auto n = std::min<uint64_t>(rows - part.element, most_rows - index.size());
    uint64_t width = 0;
    for (const auto column : wide) width += ColumnRangeBytes(schema.fields[column].type, columns[column], part.row, 1);
    if (width) {
      // The most rows that have room. A batch gets at least one, however wide it is.
      const auto fit = (most_bytes - part.bytes) / width;
      if (!fit && !index.empty()) break;
      n = std::clamp<uint64_t>(fit, 1, n);
      part.bytes += n * width;
    }
    index.insert(index.end(), n, static_cast<uint32_t>(part.row - begin));
    for (uint64_t i = 0; i < n; ++i) places.push_back(static_cast<int64_t>(++part.element));
    once &= rows == 1;
    if (part.element < rows) break;
    ++part.row;
    part.element = 0;
  }
  if (index.empty()) return {};

  std::pmr::vector<Column> out(resource);
  out.reserve(fields.size());
  for (size_t i = 0; i < unnest.outputs.size(); ++i) {
    const auto column = unnest.outputs[i].column;
    auto values = columns[column];
    values.offset += begin;
    if (once) out.push_back(std::move(values));
    else if (column == unnest.gap->time) out.push_back(GapTimes(budget, fields[i], values, unnest.gap->every, index, places));
    else out.push_back(GatherColumn(budget, fields[i], values, index, true));
  }
  if (unnest.position) {
    OutputColumn position(budget, fields.back(), places.size());
    std::memcpy(position.data, places.data(), places.size() * sizeof(int64_t));
    out.push_back(position.Finish());
  }
  return MakeSinkBatch(budget, plan.schema, index.size(), out);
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
  const auto step = BindEvery(every, type);
  Gap gap{time_column, 0, step, {}};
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
        if (options.within.offset) last = IfElse(IsWithin(Col(time), Col(since(i)), options.within, step, type), last, LitNull(field.type));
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
