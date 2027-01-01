// SPDX-License-Identifier: MIT
#include "query_work.h"

#include <algorithm>
#include <cmath>
#include <vector>

#include "expression.h"
#include "join.h"
#include "pipeline.h"
#include "scan.h"
#include "shared_subplan.h"
#include "some_rows.h"
#include "sort.h"
#include "stack_guard.h"
#include "topk_cutoff.h"
#include "utf8.h"

namespace quixote::detail {
// What the estimate counts, in nanoseconds of one hardware thread for a row. What these functions do not name makes the work of
// a query unknown, and it takes all threads. So a new operation, type or step takes no threads from a query that needs them,
// until somebody has measured it and names it here. benchmarks/estimated_work.py finds queries that need more than the estimate.
std::optional<double> CountedOperation(Op op) {
  switch (op) {
    case Op::Column: case Op::Literal: case Op::TypedNull: case Op::Alias: return 0;
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Negate: case Op::Cast:
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual: case Op::Between: case Op::IsIn:
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull: case Op::IfElse: case Op::NullIf: case Op::Coalesce: case Op::LookUpKey:
    case Op::CountRows: case Op::Count: case Op::Sum: case Op::Avg: case Op::Min: case Op::Max:
    case Op::CountDistinct: case Op::SumDistinct: case Op::AvgDistinct: return 2;
    case Op::Divide: case Op::IntDivide: case Op::Modulo: case Op::Round: case Op::DateAddDays: case Op::DateAddInterval:
    case Op::Year: case Op::Month: case Op::Day: case Op::Hour: case Op::Minute: case Op::DateTrunc: return 6;
    // They read texts, which counts for itself.
    case Op::Length: case Op::ByteLength: case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::Like:
    case Op::Substr: case Op::Lower: case Op::Upper: return 2;
    case Op::RegexpLike: case Op::RegexpExtract: case Op::RegexpReplace: return 200;
    default: return {};
  }
}
bool CountedType(const Type& type) {
  switch (type.id()) {
    case TypeId::Boolean: case TypeId::Int8: case TypeId::Int16: case TypeId::Int32: case TypeId::Int64:
    case TypeId::UInt8: case TypeId::UInt16: case TypeId::UInt32: case TypeId::UInt64: case TypeId::Float32: case TypeId::Float64:
    case TypeId::Decimal128: case TypeId::Date32: case TypeId::Timestamp: case TypeId::Utf8: case TypeId::kLargeUtf8: return true;
    default: return false;
  }
}
namespace {
// Conditions, keys, reductions, an order and limits, but no windows, functions of the application, or lists as rows.
bool CountedStep(const BoundPlan& stage) { return !stage.ExtendsRows(); }
bool CountedJoin(const JoinPlan& join) { return !join.asof; }

constexpr double kByte = 0.45;        // to decompress and to decode a byte, which counts in the file and decompressed
constexpr double kDecimal = 10;       // more for an operation with decimals
constexpr double kTextValue = 20;     // more for each text that an operation reads, and for each of its bytes:
constexpr double kTextValueByte = 0.6;
constexpr double kGroupedRow = 60;    // to find the group of a row, and half as much for each further key
constexpr double kFarGroup = 20;      // more if the groups do not fit into the caches, which begins at about so many:
constexpr double kManyGroups = 1 << 20;
constexpr double kText = 80;          // more for a text in a key, to hash it and to compare it, and for each of its bytes:
constexpr double kTextByte = 3;
constexpr double kBuiltRow = 50, kProbedRow = 20, kPair = 10, kSortedRow = 60, kSortedColumn = 10, kBestRow = 1;
constexpr size_t kSumsKept = 8;  // so many columns whose sum is used again
constexpr double kRowsOfFewValues = 256;  // for each value. See ScanPlan::HasFewValues().

struct Part {
  double rows = 0, seconds = 0;
  bool merges = false;
  std::vector<std::optional<double>> text;  // bytes in a row of each column, if it is a text and that is known
};

class Work {
 public:
  std::optional<Part> Of(const Input& input, const BoundPlan& plan) {
    CheckStack();
    if (!parts_left_) return {};
    --parts_left_;
    auto lowest = &plan;
    while (lowest->upstream) lowest = lowest->upstream.get();
    Part out;
    if (IsInMemory(input)) {
      out.rows = static_cast<double>(RowsInMemory(input));
      out.text = Texts(input, ReadBy(input, *lowest));
    } else if (input.scan) {
      const auto scan = Scan(input, *lowest, FirstRowsOf(plan));
      if (!scan) return {};
      out = *scan;
    } else if (input.join) {
      const auto& join = *input.join;
      if (!CountedJoin(join)) return {};
      const auto left = Of(*join.left.input, *join.left.plan);
      if (!left) return {};
      const auto right = Of(*join.right.input, *join.right.plan);
      if (!right) return {};
      // Each row meets all others with the same key. If nobody knows how many keys there are, those are all. So a join is only
      // little work if a key is known to have many values. Of several keys the best one counts: they can repeat together.
      double keys = 1, each = kPair;
      for (size_t i = 0; i < join.left_keys.size(); ++i) {
        const auto a = Values(*join.left.input, join.left.plan.get(), join.left_keys[i], true), b = Values(*join.right.input, join.right.plan.get(), join.right_keys[i], true);
        if (const auto fewest = a && b ? std::min(a, b) : a ? a : b) keys = std::max(keys, *fewest);
      }
      Part both;
      both.text = left->text;
      both.text.resize(join.left.plan->schema.fields.size());
      both.text.insert(both.text.end(), right->text.begin(), right->text.end());
      both.text.resize(join.left.plan->schema.fields.size() + join.right.plan->schema.fields.size());
      // A condition is tested for each pair, also if the join gives none of them.
      if (join.filter) for (const auto& e : join.filter->predicates) if (const auto cost = Cost(*e, both)) each += *cost; else return {};
      const auto most = std::max(left->rows, right->rows), pairs = left->rows * right->rows / keys;
      out.seconds = left->seconds + right->seconds + (left->rows * kProbedRow + right->rows * kBuiltRow) / 1e9;
      switch (join.type) {
        case JoinType::LeftSemi: case JoinType::LeftAnti: out.rows = left->rows; break;
        case JoinType::RightSemi: case JoinType::RightAnti: out.rows = right->rows; break;
        case JoinType::Inner: case JoinType::Cross: case JoinType::Left: case JoinType::Right: case JoinType::Full:
          out.rows = join.left_keys.empty() ? pairs : std::max(most, pairs);
          out.seconds += pairs * each / 1e9;
          each = 0;
          break;
        default: return {};
      }
      if (join.filter) out.seconds += pairs * each / 1e9;  // Joins that only keep rows, or drop them.
      out.merges = true;
      for (size_t c = 0; c < input.schema.fields.size(); ++c) out.text.push_back(both.text[SourceOf(join, c)]);
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan);
      if (!right) return {};
      out.rows = left->rows + right->rows;
      out.seconds = left->seconds + right->seconds + (input.set_op->kind == SetKind::UnionAll ? 0 : out.rows * kGroupedRow / 1e9);
      out.merges = left->merges || right->merges || input.set_op->kind != SetKind::UnionAll;
      for (size_t c = 0; c < std::min(left->text.size(), right->text.size()); ++c)
        out.text.push_back(left->text[c] && right->text[c] ? std::max(left->text[c], right->text[c]) : std::nullopt);
    } else {
      return {};
    }
    std::vector<const BoundPlan*> stages;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
    while (!stages.empty()) {
      const auto* stage = stages.back();
      stages.pop_back();
      if (!Step(input, *stage, OnlyFirstRows(*stage, stages.empty() ? nullptr : stages.back()), out)) return {};
    }
    return out;
  }

 private:
  // Whether a sort only finds the first rows, because itself or the next step has a limit. Otherwise it has to sort all.
  static bool OnlyFirstRows(const BoundPlan& stage, const BoundPlan* next) {
    const auto* limit = stage.row_limit ? &stage : next && next->row_limit && next->order.empty() && !next->aggregate && next->predicates.empty() ? next : nullptr;
    return limit && FusesTopK(stage, *limit) && *limit->row_limit + limit->row_offset <= kLateTopKMaxRows;
  }
  // The step that only finds the first rows of what the lowest step gives, or null, and how many. Only if the scan can compare the
  // first key with the worst of the best rows so far. Otherwise it can have to read all rows.
  static std::pair<const BoundPlan*, double> FirstRowsOf(const BoundPlan& plan) {
    const BoundPlan *next = nullptr, *order = nullptr, *stage = &plan;
    for (; stage->upstream; stage = stage->upstream.get()) next = order, order = stage;
    const bool plain = !stage->aggregate && !stage->single_row && !stage->row_limit && stage->order.empty() && stage->distinct == BoundPlan::Distinct::None;
    if (!order || !plain || order->order.empty() || order->aggregate || !OnlyFirstRows(*order, next)) return {};
    const auto column = order->order.front().column;
    if (column >= stage->values.size() || stage->values[column]->op != Op::Column) return {};
    if (const auto& type = stage->values[column]->type; type.has_byte_offsets() || !TopKCutoff::Supports(type)) return {};
    const auto& limit = order->row_limit ? *order : *next;
    return {order, static_cast<double>(*limit.row_limit + limit.row_offset)};
  }
  // The columns that the lowest step reads.
  std::vector<bool> ReadBy(const Input& input, const BoundPlan& plan) {
    std::vector<bool> read(input.schema.fields.size(), false);
    for (const auto* list : {&plan.predicates, &plan.keys, &plan.values})
      for (const auto& e : *list) Each(*e, [&](const BoundExpr& op) { if (op.op == Op::Column) read[op.column] = true; });
    return read;
  }

  std::optional<Part> Scan(const Input& input, const BoundPlan& plan, std::pair<const BoundPlan*, double> first) {
    const auto read = ReadBy(input, plan);
    // What neither the order nor a condition needs is read for the rows that are among the best of their time, or for fewer.
    const auto [first_rows, best] = first;
    std::vector<bool> late(read.size(), first_rows != nullptr);
    const auto needed = [&](const BoundExpr& e) { Each(e, [&](const BoundExpr& op) { if (op.op == Op::Column) late[op.column] = false; }); };
    if (first_rows) {
      for (const auto& e : plan.predicates) needed(*e);
      for (const auto& key : first_rows->order) if (key.column < plan.values.size()) needed(*plan.values[key.column]);
    }
    const auto width = read.size();
    std::vector<size_t> columns;
    for (size_t c = 0; c < width; ++c) if (read[c]) columns.push_back(c);
    if (!std::ranges::all_of(columns, [&](size_t c) { return CountedType(input.schema.fields[c].type); })) return {};
    const auto costs = input.scan->CostsOf(columns);
    if (!costs) return {};
    double left = 1;
    if (!plan.predicates.empty())
      if (const auto known = input.scan->EstimateScan(plan.predicates, std::vector<bool>(width, false)); known && known->total_rows)
        left = static_cast<double>(known->surviving_rows) / static_cast<double>(known->total_rows);
    Part out{.rows = costs->rows * left, .text = std::vector<std::optional<double>>(width)};
    const auto touched = best * (1 + std::log(std::max(1.0, costs->rows / std::max(1.0, best))));  // See FetchPays().
    for (size_t i = 0; i < columns.size(); ++i) {
      const auto share = late[columns[i]] ? 1 - std::exp(-touched / std::max(1.0, costs->columns[i].pages)) : 1;
      out.seconds += costs->columns[i].bytes * left * kByte * share / 1e9;
      if (input.schema.fields[columns[i]].type.has_byte_offsets() && costs->rows) out.text[columns[i]] = costs->columns[i].plain / costs->rows;
    }
    return out;
  }

  // Calls see(columns, row, count) for a few rows from all over a table in memory.
  template <typename See>
  static bool SeeSome(const Input& input, const std::vector<bool>& wanted, const See& see) {
    constexpr uint64_t kPieces = 32, kPieceRows = 16;
    const auto all = RowsInMemory(input), pieces = std::min(kPieces, all / kPieceRows + 1);
    std::vector<uint64_t> begins;
    for (uint64_t piece = 0; piece < pieces; ++piece) begins.push_back(all / pieces * piece);
    return VisitSomeRows(input, wanted, begins, kPieceRows, [&](size_t, std::span<const Column> columns, uint64_t row, uint64_t count) { see(columns, row, count); });
  }

  static std::vector<std::optional<double>> Texts(const Input& input, std::vector<bool> wanted) {
    const auto& fields = input.schema.fields;
    std::vector<double> bytes(fields.size(), 0);
    for (size_t c = 0; c < fields.size(); ++c) wanted[c] = wanted[c] && fields[c].type.has_byte_offsets();
    std::vector<std::optional<double>> text(fields.size());
    if (std::ranges::find(wanted, true) == wanted.end()) return text;
    double rows = 0;
    const bool seen = SeeSome(input, wanted, [&](std::span<const Column> columns, uint64_t row, uint64_t count) {
      rows += static_cast<double>(count);
      for (size_t c = 0; c < fields.size(); ++c)
        if (wanted[c]) bytes[c] += static_cast<double>(StringOffset(columns[c], columns[c].offset + row + count) - StringOffset(columns[c], columns[c].offset + row));
    });
    for (size_t c = 0; c < fields.size(); ++c) if (seen && wanted[c]) text[c] = rows ? bytes[c] / rows : 0;
    return text;
  }

  // The place of an output column of a join among the columns of both sides.
  static size_t SourceOf(const JoinPlan& join, size_t column) {
    const bool only_right = join.type == JoinType::RightSemi || join.type == JoinType::RightAnti;
    return !join.output_columns.empty() ? join.output_columns[column] : only_right ? join.left.plan->schema.fields.size() + column : column;
  }

  // At most how many values a column can have that a step gives, or the input itself if there is none. For whole numbers
  // and dates the least and the greatest one tell. Nothing if nobody knows. With `all`, it has to be likely that the column has
  // most of them: few numbers that lie far apart, or are computed from others, can have come from a column with very many.
  std::optional<double> Values(const Input& input, const BoundPlan* step, size_t column, bool all) {
    CheckStack();
    if (!parts_left_) return {};
    --parts_left_;
    if (step) {
      const auto* below = step->upstream.get();
      if (step->host_groups || step->unnest) return {};
      if (step->AddsColumns()) return column < (below ? below->schema : input.schema).fields.size() ? Values(input, below, column, all) : std::nullopt;
      const auto& from = step->aggregate ? step->keys : step->values;
      return column < from.size() ? Values(input, below, *from[column], all) : std::nullopt;
    }
    if (input.join) {
      const auto& join = *input.join;
      const auto left = join.left.plan->schema.fields.size(), c = SourceOf(join, column);
      return c < left ? Values(*join.left.input, join.left.plan.get(), c, all) : Values(*join.right.input, join.right.plan.get(), c - left, all);
    }
    if (input.set_op) {
      const auto a = Values(*input.set_op->left.input, input.set_op->left.plan.get(), column, all), b = Values(*input.set_op->right.input, input.set_op->right.plan.get(), column, all);
      return a && b ? std::optional(*a + *b) : std::nullopt;
    }
    if (!input.scan && !input.table) return {};
    std::vector<bool> wanted(input.schema.fields.size(), false);
    wanted[column] = true;
    ScanColumnStats found;
    double rows = 0;
    if (IsInMemory(input)) {
      rows = static_cast<double>(RowsInMemory(input));
      SeeSome(input, wanted, [&](std::span<const Column> columns, uint64_t row, uint64_t count) { AddIntBounds(columns[column], input.schema.fields[column].type, row, count, found); });
    } else if (const auto known = input.scan->EstimateScan({}, wanted); known && column < known->columns.size()) {
      found = known->columns[column];
      rows = static_cast<double>(known->total_rows);
    }
    constexpr double kGaps = 10;  // The numbers of the orders in TPC-H are a quarter of all.
    const auto values = static_cast<double>(found.max_int) - static_cast<double>(found.min_int) + 1;
    const auto range = found.has_int_bounds && (!all || values <= kGaps * rows) ? std::optional(values) : std::nullopt;
    if (all || IsInMemory(input)) return range;
    // The dictionaries of a file tell two bounds. The first one is good if there are many small pages, the other if there are none.
    const auto few = input.scan->HasFewValues(column) ? std::optional(std::max(1.0, rows / kRowsOfFewValues)) : std::nullopt;
    auto most = range;
    for (const auto& bound : {few, input.scan->MostValues(column)}) if (bound) most = std::min(most.value_or(*bound), *bound);
    return most;
  }
  // The same for what an expression gives for the rows of a step.
  std::optional<double> Values(const Input& input, const BoundPlan* step, const BoundExpr& e, bool all) {
    if (all) {
      const auto* column = &e;
      while (column->op == Op::Cast && column->left->type.integer_bits() && column->type.integer_bits() >= column->left->type.integer_bits()) column = column->left.get();
      return column->op == Op::Column ? Values(input, step, column->column, true) : std::nullopt;
    }
    std::vector<size_t> columns;
    bool known = true;
    Each(e, [&](const BoundExpr& op) {
      if (op.op == Op::Column && std::ranges::find(columns, op.column) == columns.end()) columns.push_back(op.column);
      known = known && !IsReduction(op.op);
    });
    std::optional<double> out;
    if (known) out = 1;
    for (const auto c : columns) if (const auto of = out ? Values(input, step, c, false) : std::nullopt) *out *= *of; else return {};
    return out;
  }

  // Calls `look` for an expression and all its parts, as long as there are not too many.
  template <typename Look>
  void Each(const BoundExpr& e, const Look& look) {
    CheckStack();
    if (!exprs_left_) return;
    --exprs_left_;
    look(e);
    for (const auto* part : {&e.left, &e.right, &e.otherwise}) if (*part) Each(**part, look);
    for (const auto& field : e.fields) if (field) Each(*field, look);
  }

  // Nanoseconds to compute an expression for a row. Nothing if it does something that nobody has counted.
  std::optional<double> Cost(const BoundExpr& e, const Part& part) {
    double each = 0;
    bool known = true;
    Each(e, [&](const BoundExpr& op) {
      const auto one = CountedOperation(op.op);
      known = known && one && CountedType(op.type) && op.part_casts.empty();
      if (!known || !*one) return;
      each += *one;
      bool decimal = op.type.id() == TypeId::Decimal128;
      // A text is compared with '' by its length.
      const auto is_empty = [](const auto& value) { return value && value->op == Op::Literal && value->type.has_byte_offsets() && value->text.empty(); };
      const bool by_length = (op.op == Op::Equal || op.op == Op::NotEqual) && (is_empty(op.left) || is_empty(op.right));
      const auto reads = [&](const BoundExpr* value) {
        if (!value) return;
        decimal = decimal || value->type.id() == TypeId::Decimal128;
        if (!value->type.has_byte_offsets() || value->op == Op::Literal) return;
        const auto bytes = TextOf(*value, part);
        known = known && bytes && op.op != Op::Cast;  // A cast from a text reads it, and that takes longer.
        if (!by_length) each += kTextValue + bytes.value_or(0) * kTextValueByte;
      };
      for (const auto* value : {&op.left, &op.right, &op.otherwise}) reads(value->get());
      for (const auto& value : op.fields) reads(value.get());
      known = known && (op.op != Op::Cast || !op.type.has_byte_offsets());
      if (decimal) each += kDecimal;
    });
    return known ? std::optional(each) : std::nullopt;
  }
  // Bytes of a text for a row. None of the counted operations makes one that is much longer than those that it reads.
  std::optional<double> TextOf(const BoundExpr& e, const Part& part) {
    CheckStack();
    if (!exprs_left_) return {};
    --exprs_left_;
    if (e.op == Op::Column) return e.column < part.text.size() ? part.text[e.column] : std::nullopt;
    if (e.op == Op::Literal) return static_cast<double>(e.text.size());
    std::optional<double> most = 0;
    const auto reads = [&](const BoundExpr* value) {
      if (!value || !most || !value->type.has_byte_offsets()) return;
      const auto bytes = TextOf(*value, part);
      most = bytes ? std::max(most, bytes) : std::nullopt;
    };
    for (const auto* value : {&e.left, &e.right, &e.otherwise}) reads(value->get());
    for (const auto& value : e.fields) reads(value.get());
    return most;
  }

  // The column x in sum(x), avg(x), and in sum(x + 1) or sum(x - 1) with any whole number, if such sums are made from one. See Accumulate().
  static std::optional<size_t> SummedColumn(const BoundExpr& e) {
    const auto narrow = [](const BoundExpr& x) { return x.op == Op::Column && x.type.integer_bits() && x.type.integer_bits() <= 32; };
    if (e.op == Op::Avg && e.left && narrow(*e.left)) return e.left->column;
    if (e.op != Op::Sum || !e.left || e.type != Type::Int64) return {};
    const auto* x = e.left.get();
    if ((x->op == Op::Add || x->op == Op::Subtract) && x->type == Type::Int64 && x->right->op == Op::Literal) x = x->left.get();
    if (x->op == Op::Cast && x->type == Type::Int64) x = x->left.get();
    return narrow(*x) ? std::optional(x->column) : std::nullopt;
  }

  bool Step(const Input& input, const BoundPlan& stage, bool only_first, Part& part) {
    if (!CountedStep(stage)) return false;
    double each = 0;
    const auto count = [&](const BoundExpr& e) {
      const auto cost = Cost(e, part);
      each += cost.value_or(0);
      return cost.has_value();
    };
    // More for a text by which rows are put together or in order.
    const auto compare = [&](const Type& type, std::optional<double> bytes) {
      if (type.has_byte_offsets()) each += kText + bytes.value_or(0) * kTextByte;
      return !type.has_byte_offsets() || bytes;
    };
    // At most how many values.
    const auto values_of = [&](const BoundExpr& e) { return std::min(part.rows, Values(input, stage.upstream.get(), e, false).value_or(part.rows)); };
    // A text key with few values can come from files with its places in a dictionary, and each value is hashed once in a batch. Not if
    // the step reads the texts for something else. See ConsumerTextUsage().
    const auto comes_coded = [&](const BoundExpr& key) {
      bool coded = key.op == Op::Column;
      for (const auto& e : stage.values) {
        coded = coded && !IsDistinctAggregate(e->op);
        if (e->op == Op::Count && e->left && e->left->op == Op::Column) continue;
        Each(*e, [&](const BoundExpr& op) { coded = coded && !(op.op == Op::Column && op.column == key.column); });
      }
      return coded;
    };
    // Nobody knows how many rows a condition keeps, beyond what the scan has counted already. So the next steps get all of them.
    for (const auto& e : stage.predicates) if (!count(*e)) return false;
    bool distinct = false;
    std::vector<std::optional<double>> text;  // The keys come first among the columns that a step gives.
    double groups = 1, different = 0;
    for (const auto& e : stage.keys) {
      text.push_back(TextOf(*e, part));
      const auto values = values_of(*e);
      const bool hashed_once = text.back() && values <= part.rows / kRowsOfFewValues && comes_coded(*e);
      if (!count(*e) || (!hashed_once && !compare(e->type, text.back()))) return false;
      groups = std::min(part.rows, groups * values);
    }
    if (!stage.keys.empty()) each += kGroupedRow * (0.5 + 0.5 * static_cast<double>(stage.keys.size())) + (groups > kManyGroups ? kFarGroup : 0);
    std::vector<size_t> summed;
    for (const auto& e : stage.values) {
      text.push_back(TextOf(*e, part));
      // Without groups, sum(x), sum(x + 1), sum(x + 2) and so on come from one sum.
      if (const auto x = stage.keys.empty() ? SummedColumn(*e) : std::nullopt) {
        if (std::ranges::find(summed, *x) != summed.end()) continue;
        if (summed.size() < kSumsKept) summed.push_back(*x);
      }
      if (!count(*e)) return false;
      if (!IsDistinctAggregate(e->op)) continue;
      if (!compare(e->left->type, TextOf(*e->left, part))) return false;
      distinct = true;
      different = std::max(different, std::min(part.rows, groups * values_of(*e->left)));
    }
    if (distinct) each += kGroupedRow + (different > kManyGroups ? kFarGroup : 0);
    if (!stage.order.empty()) {
      each += only_first ? kBestRow : kSortedRow;
      for (const auto& bytes : text) each += kSortedColumn + bytes.value_or(0) * kTextValueByte;
    }
    for (const auto& key : stage.order) if (key.column >= text.size() || !compare(stage.schema.fields[key.column].type, text[key.column])) return false;
    // The best rows are few, and so are totals without keys.
    part.merges = part.merges || !stage.keys.empty() || distinct || (!stage.order.empty() && !only_first);
    part.seconds += part.rows * each / 1e9;
    if (stage.single_row || (stage.aggregate && stage.keys.empty())) part.rows = 1;
    if (stage.aggregate && !stage.keys.empty()) part.rows = groups;
    if (stage.row_limit) part.rows = std::min(part.rows, static_cast<double>(*stage.row_limit));
    part.text = std::move(text);
    return exprs_left_ > 0;
  }

  // Expressions and plans can share parts. To count must not take longer than the threads save.
  size_t parts_left_ = 256, exprs_left_ = 16384;
};
}  // namespace

std::size_t WorthThreads(std::optional<QueryWork> work, std::size_t threads, std::size_t cores) {
  if (cores <= kFewestThreads) return threads;
  const auto most = std::min(threads, cores);
  if (!work || most <= kFewestThreads) return most;
  // With n threads a query takes seconds / n + n * each, which is least here:
  const double each = work->merges ? 0.0012 : 0.0002;
  return static_cast<std::size_t>(std::clamp(std::sqrt(work->seconds / each), static_cast<double>(kFewestThreads), static_cast<double>(most)));
}

std::optional<QueryWork> EstimateWork(const QueryData& query) {
  const auto part = Work().Of(*query.input, *query.plan);
  return part ? std::optional(QueryWork{part->seconds, part->merges}) : std::nullopt;
}
}  // namespace quixote::detail
