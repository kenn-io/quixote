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
#include "utf8.h"

namespace quixote::detail {
namespace {
// Nanoseconds of one hardware thread, measured with ClickBench and TPC-H.
constexpr double kByte = 0.45;      // to decompress and to decode a byte, which counts in the file and decompressed
constexpr double kValue = 0.3;      // for each operation of an expression
constexpr double kTotal = 1;        // for a sum, a count and the like
constexpr double kPattern = 150;    // for a regular expression
constexpr double kTextValue = 15;   // for an operation that reads a text, and for each of its bytes:
constexpr double kTextValueByte = 0.2;
constexpr double kGroupedRow = 40;  // to find the group of a row, and half as much for each further key
constexpr double kText = 80;        // more for a text in a key, to hash it and to compare it, and for each of its bytes:
constexpr double kTextByte = 1;
constexpr double kBuiltRow = 50, kProbedRow = 20, kPair = 10, kSortedRow = 60, kWindowRow = 150;
// A filter keeps so much of the rows if nobody knows better.
constexpr double kKept = 0.3;

struct Part {
  double rows = 0, seconds = 0;
  bool merges = false;
  std::vector<double> text;  // bytes in a row of each column of the input, if it is a text and that is known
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
      const auto read = ReadBy(input, *lowest, BestRowsOf(plan, *lowest).sort);
      // Nobody has counted the elements of lists, also not those in a struct.
      for (size_t c = 0; c < read.size(); ++c) if (read[c] && input.schema.fields[c].type.is_nested()) return {};
      out.rows = static_cast<double>(RowsInMemory(input));
      out.text = Texts(input, read);
    } else if (input.scan) {
      const auto scan = Scan(input, *lowest, input.scan->CanFetchPositions() ? BestRowsOf(plan, *lowest) : BestRows{});
      if (!scan) return {};
      out = *scan;
    } else if (input.join) {
      const auto& join = *input.join;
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
      // A condition is tested for each pair, also if the join gives none of them.
      if (join.filter) for (const auto& e : join.filter->predicates) each += Cost(*e, {});
      const auto most = std::max(left->rows, right->rows), pairs = left->rows * right->rows / keys;
      out.seconds = left->seconds + right->seconds + (left->rows * kProbedRow + right->rows * kBuiltRow) / 1e9;
      switch (join.type) {
        case JoinType::LeftSemi: case JoinType::LeftAnti: out.rows = left->rows; break;
        case JoinType::RightSemi: case JoinType::RightAnti: out.rows = right->rows; break;
        default:
          out.rows = join.asof ? left->rows : join.left_keys.empty() ? pairs : std::max(most, pairs);
          out.seconds += std::min(pairs, out.rows) * each / 1e9;
          each = 0;
      }
      if (join.filter) out.seconds += pairs * each / 1e9;  // Joins that only keep rows, or drop them.
      out.merges = true;
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan);
      if (!right) return {};
      out.rows = left->rows + right->rows;
      out.seconds = left->seconds + right->seconds + (input.set_op->kind == SetKind::UnionAll ? 0 : out.rows * kGroupedRow / 1e9);
      out.merges = left->merges || right->merges || input.set_op->kind != SetKind::UnionAll;
    } else {
      return {};
    }
    std::vector<const BoundPlan*> stages;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
    while (!stages.empty()) {
      const auto* stage = stages.back();
      stages.pop_back();
      if (!Step(input, *stage, FirstRows(*stage, stages.empty() ? nullptr : stages.back()) != 0, out)) return {};
    }
    return out;
  }

 private:
  // How many of the first rows of a sort are asked for, by itself or by the next step. Zero if it has to sort all.
  static uint64_t FirstRows(const BoundPlan& stage, const BoundPlan* next) {
    const auto* limit = stage.row_limit ? &stage : next && next->row_limit && next->order.empty() && !next->aggregate && next->predicates.empty() ? next : nullptr;
    if (!limit || !FusesTopK(stage, *limit)) return 0;
    const auto rows = *limit->row_limit + limit->row_offset;
    return rows <= kLateTopKMaxRows ? rows : 0;
  }
  // The step that sorts the rows of the scan, if only the first ones are asked for. The other columns are then read for these.
  struct BestRows { const BoundPlan* sort = nullptr; uint64_t rows = 0; };
  static BestRows BestRowsOf(const BoundPlan& plan, const BoundPlan& lowest) {
    if (lowest.aggregate || lowest.distinct != BoundPlan::Distinct::None || lowest.ExtendsRows()) return {};
    const BoundPlan* above = nullptr;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->upstream.get() == &lowest || stage == &lowest)
        if (const auto rows = FirstRows(*stage, above)) return {stage, rows};
      above = stage;
    }
    return {};
  }

  // The columns that the lowest step reads of all rows, or of all but the best ones.
  std::vector<bool> ReadBy(const Input& input, const BoundPlan& plan, const BoundPlan* best) {
    std::vector<bool> read(input.schema.fields.size(), false);
    const auto mark = [&](const BoundExpr& e) { Each(e, [&](const BoundExpr& op) { if (op.op == Op::Column) read[op.column] = true; }); };
    for (const auto& e : plan.predicates) mark(*e);
    if (best) {
      for (const auto& key : best->order) if (key.column < plan.values.size()) mark(*plan.values[key.column]);
    } else {
      for (const auto* list : {&plan.keys, &plan.values}) for (const auto& e : *list) mark(*e);
    }
    return read;
  }

  std::optional<Part> Scan(const Input& input, const BoundPlan& plan, const BestRows& best) {
    const auto read = ReadBy(input, plan, nullptr), sorted = best.sort ? ReadBy(input, plan, best.sort) : read;
    const auto width = read.size();
    std::vector<size_t> columns;
    for (size_t c = 0; c < width; ++c) if (read[c]) columns.push_back(c);
    const auto costs = input.scan->CostsOf(columns);
    if (!costs) return {};
    double left = 1;
    if (!plan.predicates.empty())
      if (const auto known = input.scan->EstimateScan(plan.predicates, std::vector<bool>(width, false)); known && known->total_rows)
        left = static_cast<double>(known->surviving_rows) / static_cast<double>(known->total_rows);
    Part out{.rows = costs->rows * left, .text = std::vector<double>(width, 0)};
    for (size_t i = 0; i < columns.size(); ++i) {
      // The best rows can be anywhere, so few of them can need many pages.
      const auto part = sorted[columns[i]] ? left : std::min(left, 1 - std::exp(-static_cast<double>(best.rows) / costs->columns[i].pages));
      out.seconds += costs->columns[i].bytes * part * kByte / 1e9;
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

  static std::vector<double> Texts(const Input& input, std::vector<bool> wanted) {
    const auto& fields = input.schema.fields;
    std::vector<double> text(fields.size(), 0);
    for (size_t c = 0; c < fields.size(); ++c) wanted[c] = wanted[c] && fields[c].type.has_byte_offsets();
    if (std::ranges::find(wanted, true) == wanted.end()) return text;
    double rows = 0;
    SeeSome(input, wanted, [&](std::span<const Column> columns, uint64_t row, uint64_t count) {
      rows += static_cast<double>(count);
      for (size_t c = 0; c < fields.size(); ++c)
        if (wanted[c]) text[c] += static_cast<double>(StringOffset(columns[c], columns[c].offset + row + count) - StringOffset(columns[c], columns[c].offset + row));
    });
    if (rows) for (auto& bytes : text) bytes /= rows;
    return text;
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
      const auto left = join.left.plan->schema.fields.size();
      const bool only_right = join.type == JoinType::RightSemi || join.type == JoinType::RightAnti;
      const auto c = !join.output_columns.empty() ? join.output_columns[column] : only_right ? left + column : column;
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
    return found.has_int_bounds && (!all || values <= kGaps * rows) ? std::optional(values) : std::nullopt;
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

  // Nanoseconds to compute an expression for a row.
  double Cost(const BoundExpr& e, const Part& part) {
    double each = 0;
    Each(e, [&](const BoundExpr& op) {
      if (op.op == Op::Column || op.op == Op::Literal) return;
      each += op.op == Op::RegexpLike || op.op == Op::RegexpExtract || op.op == Op::RegexpReplace ? kPattern : IsReduction(op.op) ? kTotal : kValue;
      for (const auto* value : {&op.left, &op.right, &op.otherwise}) {
        if (!*value || !(*value)->type.has_byte_offsets() || (*value)->op == Op::Literal) continue;
        each += kTextValue;
        if ((*value)->op == Op::Column && (*value)->column < part.text.size()) each += part.text[(*value)->column] * kTextValueByte;
      }
    });
    return each;
  }

  bool Step(const Input& input, const BoundPlan& stage, bool only_first, Part& part) {
    if (stage.call || stage.host_groups || stage.unnest) return false;
    double each = 0, kept = 1;
    for (const auto& e : stage.predicates) {
      each += Cost(*e, part);
      kept *= kKept;
    }
    kept = std::max(kept, kKept * kKept);
    part.seconds += part.rows * each / 1e9;
    if (!stage.predicates.empty()) part.rows *= kept;
    each = 0;
    bool distinct = false;
    for (const auto& e : stage.values) {
      each += Cost(*e, part);
      distinct = distinct || IsDistinctAggregate(e->op);
    }
    double texts = 0;
    for (const auto& e : stage.keys) {
      each += Cost(*e, part);
      if (e->type.has_byte_offsets()) texts += kText;
      Each(*e, [&](const BoundExpr& op) { if (op.op == Op::Column && op.column < part.text.size()) texts += part.text[op.column] * kTextByte; });
    }
    if (!stage.keys.empty() || stage.distinct == BoundPlan::Distinct::Rows)
      each += kGroupedRow * (0.5 + 0.5 * std::max<double>(1, static_cast<double>(stage.keys.size()))) + texts;
    if (distinct) each += kGroupedRow;
    for (const auto& e : stage.values) if (IsDistinctAggregate(e->op) && e->left && e->left->type.has_byte_offsets()) each += kText;
    if (!stage.order.empty()) each += only_first ? kTotal : kSortedRow;
    if (!stage.order.empty() && stage.schema.fields[stage.order.front().column].type.has_byte_offsets()) each += kText;
    if (stage.window) each += kWindowRow;
    // The best rows are few, and so are totals without keys.
    part.merges = part.merges || !stage.keys.empty() || distinct || stage.distinct == BoundPlan::Distinct::Rows || stage.window ||
                  (!stage.order.empty() && !only_first);
    part.seconds += part.rows * each / 1e9;
    if (stage.single_row || (stage.aggregate && stage.keys.empty())) part.rows = 1;
    if (stage.aggregate && !stage.keys.empty()) {
      std::optional<double> groups = 1;
      for (const auto& e : stage.keys) if (const auto of = Values(input, stage.upstream.get(), *e, false)) *groups *= *of; else { groups.reset(); break; }
      if (groups) part.rows = std::min(part.rows, *groups);
    }
    if (stage.row_limit) part.rows = std::min(part.rows, static_cast<double>(*stage.row_limit));
    part.text.clear();
    return exprs_left_ > 0;
  }

  // Expressions and plans can share parts. To count must not take longer than the threads save.
  size_t parts_left_ = 256, exprs_left_ = 16384;
};
}  // namespace

std::size_t WorthThreads(QueryWork work, std::size_t threads, std::size_t cores) {
  if (threads <= kFewestThreads) return threads;
  constexpr double kSecondThread = 0.2;
  const double each = work.merges ? 0.0008 : 0.0001;
  // With n threads a query takes seconds / n + n * each, which is least here:
  auto best = std::sqrt(work.seconds / each);
  const auto all = static_cast<double>(threads), real = static_cast<double>(cores ? std::min(cores, threads) : threads);
  if (best > real) best = std::max(real, real + (std::sqrt(kSecondThread * work.seconds / each) - real) / kSecondThread);
  return static_cast<std::size_t>(std::clamp(best, static_cast<double>(kFewestThreads), all));
}

std::optional<QueryWork> EstimateWork(const QueryData& query) {
  const auto part = Work().Of(*query.input, *query.plan);
  return part ? std::optional(QueryWork{part->seconds, part->merges}) : std::nullopt;
}
}  // namespace quixote::detail
