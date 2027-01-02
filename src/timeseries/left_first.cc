// SPDX-License-Identifier: MIT
#include "left_first.h"
#include "../nested.h"
#include "../pipeline.h"
#include "../runtime_filter.h"
#include "../scan.h"
#include "../set_ops.h"
#include "../utf8.h"
#include "../vendor/arrow/bit_util.h"
#include "series_index.h"
#include "window_join.h"
#include <algorithm>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;
constexpr size_t kMostText = 64 << 10;  // of a key that the scan compares its rows with
constexpr uint64_t kRightRows = 16;     // To put a left row in a filter takes about as long as to test this many right ones.

ExprPtr LessEqual(ExprPtr a, ExprPtr b) {
  auto out = std::make_shared<BoundExpr>(BoundExpr{Op::LessEqual, Type::Boolean, true});
  out->left = std::move(a);
  out->right = std::move(b);
  return out;
}

// About how many rows a part of the query gives at most. What nobody knows, such as the rows of a stream, counts as very many.
uint64_t RowsOf(const Input& input) {
  CheckStack();
  constexpr uint64_t kUnknown = uint64_t{1} << 40;
  if (input.join) return std::max(RowsOf(*input.join->left.input), RowsOf(*input.join->right.input));
  if (input.set_op) return RowsOf(*input.set_op->left.input) + RowsOf(*input.set_op->right.input);
  if (input.table) return input.table->num_rows();
  return (input.scan ? input.scan->EstimatedRows() : input.estimated_rows).value_or(kUnknown);
}
// How many rows a part may keep in memory until it has given its last one: the right side of a join, and what a step groups or puts in order.
uint64_t RowsKept(const JoinChild& part) {
  CheckStack();
  uint64_t rows = 0;
  if (const auto& join = part.input->join) rows = RowsKept(join->left) + RowsKept(join->right) + RowsOf(*join->right.input);
  if (const auto& both = part.input->set_op) rows = RowsKept(both->left) + RowsKept(both->right);
  bool limited = false;
  for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
    limited = limited || (stage->row_limit && *stage->row_limit <= FewRows().rows);
    const bool groups = (stage->aggregate && !stage->keys.empty()) || stage->distinct != BoundPlan::Distinct::None || stage->host_groups || stage->window;
    if (groups || (!stage->order.empty() && !limited)) return rows + RowsOf(*part.input);
  }
  return rows;
}
}  // namespace

FewRowsLimits& FewRows() {
  static FewRowsLimits limits;
  return limits;
}

ExprPtr LeftFirst::ValueAt(size_t place, const Type& type) {
  values_->Want(place);
  conditions_.values.push_back({values_, place});
  return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, type, true, WaitingConditions::kFirstValue + conditions_.values.size() - 1});
}

void LeftFirst::AddNumbers(size_t left, size_t right, std::optional<Int128> add_to_first, std::optional<Int128> add_to_last) {
  const auto& type = join_.right.plan->schema.fields[right].type;
  if (!IsPlainNumber(type) || join_.left.plan->schema.fields[left].type != type || (!add_to_first && !add_to_last)) return;
  numbers_.push_back({left, add_to_first, add_to_last, type, places_});
  const auto column = std::make_shared<const BoundExpr>(BoundExpr{Op::Column, type, join_.right.plan->schema.fields[right].nullable, right});
  if (add_to_first) conditions_.exprs.push_back(LessEqual(ValueAt(places_, type), column));
  if (add_to_last) conditions_.exprs.push_back(LessEqual(column, ValueAt(places_ + 1, type)));
  places_ += 2;
}

std::shared_ptr<LeftFirst> LeftFirst::Make(const JoinPlan& join, uint64_t limit, size_t contexts) {
  if (!FewRows().rows) return nullptr;
  // Every context that has begun with the left side keeps the rows that it works on while the right side needs room.
  constexpr uint64_t kContextBytes = 1 << 20;
  if (limit / contexts < kContextBytes) return nullptr;
  // A grouping, a sort or a join goes by the memory that is left when it starts. If the left side has one, and both sides could fill half of the
  // memory, the right side has to come first, as its rows can have no other place. A row takes about 32 bytes, with what belongs to it.
  constexpr uint64_t kRowBytes = 32;
  const auto kept = RowsKept(join.left);
  if (kept && kept + RowsKept(join.right) + RowsOf(*join.right.input) > limit / 2 / kRowBytes) return nullptr;
  const auto& match = *join.asof;
  std::shared_ptr<LeftFirst> out(new LeftFirst(join));
  const auto& right = *join.right.input;
  out->right_rows_ = right.table ? right.table->num_rows() : right.scan ? right.scan->EstimatedRows().value_or(0) : 0;
  if (const auto& all = match.aggregates) {
    // The last row before a range can count for it, too. Then the range says nothing about its time, unless that row has to be of some age.
    auto first = all->start;
    if (all->valid_at_start) first = all->oldest;
    if (all->holding) first = all->holding->valid_for ? all->oldest : std::nullopt;
    const auto from = match.left_start.value_or(match.left_time), to = match.left_end.value_or(match.left_time);
    out->AddNumbers(from, match.right_time, first, from == to ? all->end : std::nullopt);
    if (from != to) out->AddNumbers(to, match.right_time, {}, all->end);
    out->ends_ = PieceFilter::Ends{all->start ? from : to, all->end ? to : from, first, all->end};
    // Of the rows before the start only the last one counts then. Without a start all do.
    if (!first && all->start) out->ends_->add_to_first = all->start, out->ends_->beyond = PieceFilter::Ends::Beyond::Newest;
  } else {
    // Nothing on this side of the time counts, and on the other one only what is near enough, if the join says how near.
    const auto within = match.within ? std::optional(Int128{*match.within}) : std::nullopt;
    if (match.forward) out->AddNumbers(match.left_time, match.right_time, 0, within);
    else out->AddNumbers(match.left_time, match.right_time, within ? std::optional(-*within) : std::nullopt, 0);
    const auto distance = within.value_or(0);
    out->ends_ = PieceFilter::Ends{match.left_time, match.left_time, match.forward ? Int128{0} : -distance, match.forward ? distance : Int128{0},
                                   within ? PieceFilter::Ends::Beyond::Nothing : match.forward ? PieceFilter::Ends::Beyond::Oldest : PieceFilter::Ends::Beyond::Newest};
  }
  out->times_ = out->numbers_.size();
  for (const auto& number : out->numbers_) {
    if (number.add_to_first) out->time_places_.push_back(number.place);
    if (number.add_to_last) out->time_places_.push_back(number.place + 1);
  }
  for (size_t k = 0; k < join.left_keys.size(); ++k) {
    const auto left = join.left_keys[k], right = join.right_keys[k];
    const auto& field = join.right.plan->schema.fields[right];
    if (field.type.has_byte_offsets() && join.left.plan->schema.fields[left].type == field.type) {
      out->texts_.push_back({left, field.type, out->places_});
      auto same = std::make_shared<BoundExpr>(BoundExpr{Op::Equal, Type::Boolean, true});
      same->left = std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, right});
      same->right = out->ValueAt(out->places_++, field.type);
      out->conditions_.exprs.push_back(std::move(same));
    } else {
      out->AddNumbers(left, right, 0, 0);
    }
  }
  return out->conditions_.empty() && !out->MakesPieces() ? nullptr : out;
}

void LeftFirst::ScanReads(std::span<const WaitingConditions::Value> values) {
  scan_knows_times_ |= !time_places_.empty() && std::ranges::all_of(time_places_, [&](size_t place) {
    return std::ranges::any_of(values, [&](const auto& value) { return value.row == values_ && value.column == place; });
  });
}

bool LeftFirst::Look(QueryState& query, OutputState& left) {
  if (known_.load(std::memory_order_acquire)) return true;
  if (looks_.exchange(true, std::memory_order_acquire)) return false;
  const auto most_bytes = std::min<uint64_t>(FewRows().bytes, query.budget()->state()->limit / 16);
  bool all = false, wake = false;
  while (!all && rows_ <= FewRows().rows && bytes_ <= most_bytes) {
    std::optional<Batch> batch;
    {
      std::lock_guard lock(left.mutex);
      batch = left.TakeBatch(&wake);
      all = !batch && left.finished;
    }
    if (batch) {
      Add(*batch, *query.budget());
      batches_.push_back(std::move(*batch));
    } else if (!all) {
      looks_.store(false, std::memory_order_release);
      if (wake) query.Wake();
      return false;
    }
  }
  if (all) {
    SetValues();
    MakePieces(query);
    MakeFilters(query);
  }
  {
    std::lock_guard lock(left.mutex);
    left.GiveBack(std::move(batches_));
  }
  known_.store(true, std::memory_order_release);
  gate()->store(true, std::memory_order_release);
  query.Wake();
  return true;
}

void LeftFirst::Add(const Batch& batch, const QueryBudget& budget) {
  const auto columns = Columns(batch);
  const auto& fields = join_.left.plan->schema.fields;
  rows_ += batch.num_rows();
  // What the batch keeps: its list of columns, and of the query's memory whole buffers, which can be far longer than its rows. Batches that
  // follow each other can be parts of the same one. What belongs to the application counts by its rows.
  bytes_ += 256 + columns.size() * sizeof(Column);
  buffers_.resize(3 * columns.size());
  auto last = buffers_.begin();
  const auto keep = [&](const Column& column) {
    for (const auto* buffer : {&column.values, &column.offsets, &column.validity})
      if (const void* const at = buffer->data(); std::exchange(*last++, at) != at) bytes_ += buffer->capacity();
  };
  for (size_t c = 0; c < fields.size(); ++c) {
    const bool own = !columns[c].children && columns[c].ChargedTo(budget);
    own ? keep(columns[c]) : void(last += 3);
    if (!own) bytes_ += ColumnRangeBytes(fields[c].type, columns[c], 0, batch.num_rows());
  }
  // A row without a key or a time takes no right row.
  const auto valid = [](const Column& column, uint64_t row) {
    return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + row);
  };
  std::array<int64_t, 1024> values;
  for (auto& number : numbers_) {
    const auto& column = columns[number.column];
    for (uint64_t begin = 0; begin < batch.num_rows(); begin += values.size()) {
      const auto some = std::span(values).first(std::min<uint64_t>(values.size(), batch.num_rows() - begin));
      ReadTimes(number.type, column, begin, some);
      for (size_t i = 0; i < some.size(); ++i) {
        if (!valid(column, begin + i)) continue;
        number.first = std::min(number.first, some[i]);
        number.last = std::max(number.last, some[i]);
      }
    }
  }
  for (auto& text : texts_) {
    const auto& column = columns[text.column];
    for (uint64_t i = 0; i < batch.num_rows() && !text.differ; ++i) {
      const auto value = StringAt(column, i);
      if (!value) continue;
      if (!text.value && value->size() <= kMostText) text.value = *value;
      else text.differ = !text.value || *text.value != *value;
    }
  }
}

void LeftFirst::MakePieces(QueryState& query) {
  const auto &left = join_.left.plan->schema.fields, &right = join_.right.plan->schema.fields;
  if (!ends_ || right_rows_ / kRightRows < rows_) return;
  for (const auto end : {ends_->first, ends_->last}) if (left[end].type != right[join_.asof->right_time].type) return;
  for (size_t k = 0; k < join_.left_keys.size(); ++k) if (left[join_.left_keys[k]].type != right[join_.right_keys[k]].type) return;
  try {
    pieces_ = PieceFilter::Make(std::make_shared<BudgetResource>(query.budget()), join_.left.plan->schema, join_.left_keys, *ends_, batches_, right_rows_, scan_knows_times_);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

// If the range of time leaves only a few rows of the row groups that the scan reads. For a filter it has to read the keys of all of them.
std::optional<LeftFirst::TimeRange> LeftFirst::ShortTimeRange() const {
  if (!scan_knows_times_ || !time_column_) return {};
  const auto& scan = *filters_->scan;
  const auto& field = scan.schema().fields[*time_column_];
  const auto column = std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, *time_column_});
  Int128 from = INT64_MIN, to = INT64_MAX;
  for (const auto& number : std::span(numbers_).first(times_)) {
    if (number.add_to_first) from = std::max(from, number.first + *number.add_to_first);
    if (number.add_to_last) to = std::min(to, number.last + *number.add_to_last);
  }
  const std::vector conditions{LessEqual(NumberOrNull(field.type, from), column), LessEqual(column, NumberOrNull(field.type, to))};
  std::vector<bool> wanted(scan.schema().fields.size());
  wanted[*time_column_] = true;
  const auto estimate = scan.EstimateScan(conditions, wanted);
  if (!estimate || !estimate->columns[*time_column_].has_int_bounds) return {};
  const Int128 first = estimate->columns[*time_column_].min_int, last = estimate->columns[*time_column_].max_int;
  if (std::min(to, last) - std::max(from, first) >= (last - first) / 8) return {};
  return TimeRange{conditions, estimate->surviving_rows};
}

void LeftFirst::MakeFilters(QueryState& query) {
  if (!filters_ || filters_->scan->EstimatedRows().value_or(0) / kRightRows < rows_) return;
  const auto &left = join_.left.plan->schema.fields, &right = join_.right.plan->schema.fields;
  const auto resource = std::make_shared<BudgetResource>(query.budget());
  const auto short_range = ShortTimeRange();
  for (auto& [key, source_column, out] : filters_->keys) try {
    const auto column = join_.left_keys[key];
    const auto type = left[column].type;
    if (type != right[join_.right_keys[key]].type) continue;
    const auto& scan = *filters_->scan;
    // Calls visit(key) for each left row that has one, until that returns false.
    const auto each = [&](auto visit) {
      std::array<int64_t, 1024> values;
      for (const auto& batch : batches_) {
        const auto& from = Columns(batch)[column];
        const auto* valid = reinterpret_cast<const uint8_t*>(from.validity.data());
        for (uint64_t begin = 0; begin < batch.num_rows(); begin += values.size()) {
          const auto some = std::span(values).first(std::min<uint64_t>(values.size(), batch.num_rows() - begin));
          ReadTimes(type, from, begin, some);
          for (size_t i = 0; i < some.size(); ++i)
            if ((!from.validity.size() || bits::GetBit(valid, from.offset + begin + i)) && !visit(some[i])) return;
        }
      }
    };
    int64_t low = INT64_MAX, high = INT64_MIN;
    each([&](int64_t value) { return low = std::min(low, value), high = std::max(high, value), true; });
    // With a few different keys the scan can leave out row groups between them, too.
    std::pmr::vector<int64_t> different(resource.get());
    each([&](int64_t value) {
      const auto at = std::ranges::lower_bound(different, value);
      if (at == different.end() || *at != value) different.insert(at, value);
      return different.size() <= RuntimeFilter::kMaxPruningKeys;
    });
    const bool few = different.size() <= RuntimeFilter::kMaxPruningKeys;
    if (short_range) {
      // It is still worth it if whole row groups have none of the keys, as in a file that is in their order. One key tells.
      if (!few || different.empty()) continue;
      const auto& field = scan.schema().fields[source_column];
      const auto source = std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, source_column});
      const auto one = NumberOrNull(field.type, different[different.size() / 2]);
      auto conditions = short_range->conditions;
      conditions.push_back(LessEqual(one, source)), conditions.push_back(LessEqual(source, one));
      const auto estimate = scan.EstimateScan(conditions, std::vector<bool>(scan.schema().fields.size()));
      if (!estimate || estimate->surviving_rows > short_range->rows / 2) continue;
    }
    const auto count = few ? different.size() : rows_;
    const auto make = [&](uint64_t bytes, bool exact) {
      return std::allocate_shared<RuntimeFilter>(ResourceAllocator<RuntimeFilter>(resource), low, high, count, bytes, resource.get(), exact);
    };
    const bool exact = low <= high && RuntimeFilter::ExactWords(low, high) <= *scan.EstimatedRows() / 64;
    auto filter = make(low <= high ? RuntimeFilter::Capacity(count, low, high, exact, filters_->keys.size(), query.budget()->state()->limit) : 0, exact);
    each([&](int64_t value) { return filter->Insert(value), true; });
    // If all keys that the file tells of are there, only its first and last ones can leave out something.
    std::array<int64_t, 32> sample;
    const auto told = scan.SampleKeyBounds(source_column, sample);
    if (told && std::ranges::all_of(std::span(sample).first(told), [&](int64_t value) { return filter->Contains(value); })) filter = make(0, false);
    else if (few) filter->SetPruningKeys(different);
    out = std::move(filter);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

void LeftFirst::SetValues() {
  for (const auto& number : numbers_) {
    // Without a value no left row takes any right row.
    const bool none = number.first > number.last;
    const auto set = [&](size_t place, int64_t value, const std::optional<Int128>& add) {
      if (add) values_->SetValue(place, NumberOrNull(number.type, none ? std::nullopt : std::optional(Int128{value} + *add)));
    };
    set(number.place, number.first, number.add_to_first);
    set(number.place + 1, number.last, number.add_to_last);
  }
  for (const auto& text : texts_) {
    if (text.differ) continue;
    if (!text.value) {
      values_->SetValue(text.place, std::make_shared<const BoundExpr>(BoundExpr{Op::TypedNull, text.type, true}));
      continue;
    }
    BoundExpr literal{Op::Literal, text.type, false};
    literal.text = *text.value;
    values_->SetValue(text.place, std::make_shared<const BoundExpr>(std::move(literal)));
  }
}
}  // namespace quixote::detail
