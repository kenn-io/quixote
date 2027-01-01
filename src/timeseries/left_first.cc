// SPDX-License-Identifier: MIT
#include "left_first.h"
#include "../nested.h"
#include "../pipeline.h"
#include "../scan.h"
#include "../set_ops.h"
#include "../utf8.h"
#include "../vendor/arrow/bit_util.h"
#include "series_index.h"
#include "window_join.h"
#include <algorithm>
#include <limits>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;
constexpr size_t kMostText = 64 << 10;  // of a key that the scan compares its rows with

// Whether the values are signed numbers that a condition can be compared with.
bool IsNumber(const Type& type) {
  return (type.integer_bits() && !type.is_unsigned_integer()) || type.is_date() || type.id() == TypeId::Timestamp;
}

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
  if (!IsNumber(type) || join_.left.plan->schema.fields[left].type != type || (!add_to_first && !add_to_last)) return;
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
    if (first && all->end) out->ends_ = PieceFilter::Ends{from, to, *first, *all->end};
    else if (all->start && all->end) out->ends_ = PieceFilter::Ends{from, to, *all->start, *all->end, PieceFilter::Ends::Beyond::Newest};
  } else {
    // Nothing on this side of the time counts, and on the other one only what is near enough, if the join says how near.
    const auto within = match.within ? std::optional(Int128{*match.within}) : std::nullopt;
    if (match.forward) out->AddNumbers(match.left_time, match.right_time, 0, within);
    else out->AddNumbers(match.left_time, match.right_time, within ? std::optional(-*within) : std::nullopt, 0);
    const auto distance = within.value_or(0);
    out->ends_ = PieceFilter::Ends{match.left_time, match.left_time, match.forward ? Int128{0} : -distance, match.forward ? distance : Int128{0},
                                   within ? PieceFilter::Ends::Beyond::Nothing : match.forward ? PieceFilter::Ends::Beyond::Oldest : PieceFilter::Ends::Beyond::Newest};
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
  return out->conditions_.empty() ? nullptr : out;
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
  // To put a left row in takes about as long as to test some right ones.
  constexpr uint64_t kRightRows = 16;
  const auto &left = join_.left.plan->schema.fields, &right = join_.right.plan->schema.fields;
  if (!ends_ || right_rows_ / kRightRows < rows_) return;
  for (const auto end : {ends_->first, ends_->last}) if (left[end].type != right[join_.asof->right_time].type) return;
  for (size_t k = 0; k < join_.left_keys.size(); ++k) if (left[join_.left_keys[k]].type != right[join_.right_keys[k]].type) return;
  try {
    pieces_ = PieceFilter::Make(std::make_shared<BudgetResource>(query.budget()), join_.left.plan->schema, join_.left_keys, *ends_, batches_, right_rows_, scan_waits_);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

void LeftFirst::SetValues() {
  const auto null = [](const Type& type) { return std::make_shared<const BoundExpr>(BoundExpr{Op::TypedNull, type, true}); };
  for (const auto& number : numbers_) {
    const auto set = [&](size_t place, int64_t value, const std::optional<Int128>& add) {
      if (!add) return;
      // Without a value no left row takes any right row.
      if (number.first > number.last) return values_->SetValue(place, null(number.type));
      const auto wide = ValueBitWidth(number.type) == 64;
      const Int128 least = wide ? std::numeric_limits<int64_t>::min() : -(Int128{1} << (ValueBitWidth(number.type) - 1)), most = -least - 1;
      values_->SetValue(place, std::make_shared<const BoundExpr>(BoundExpr{Op::Literal, number.type, false, 0,
                                                                           static_cast<int64_t>(std::clamp(Int128{value} + *add, least, most))}));
    };
    set(number.place, number.first, number.add_to_first);
    set(number.place + 1, number.last, number.add_to_last);
  }
  for (const auto& text : texts_) {
    if (text.differ) continue;
    if (!text.value) {
      values_->SetValue(text.place, null(text.type));
      continue;
    }
    BoundExpr literal{Op::Literal, text.type, false};
    literal.text = *text.value;
    values_->SetValue(text.place, std::make_shared<const BoundExpr>(std::move(literal)));
  }
}
}  // namespace quixote::detail
