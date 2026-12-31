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
constexpr double kBuiltRow = 50, kProbedRow = 20, kSortedRow = 60, kWindowRow = 150;
// A filter keeps so much of the rows if nobody knows better.
constexpr double kKept = 0.3;

struct Part {
  double rows = 0, seconds = 0;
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
    if (input.table) {
      out.rows = static_cast<double>(input.table->num_rows());
      out.text = Texts(*input.table);
    } else if (input.scan && input.scan->IsInMemory()) {
      out.rows = static_cast<double>(RowsInMemory(input));
    } else if (input.scan) {
      const auto scan = Scan(input, *lowest, BestRowsOf(plan, *lowest));
      if (!scan) return {};
      out = *scan;
    } else if (input.join) {
      const auto& join = *input.join;
      const auto left = Of(*join.left.input, *join.left.plan);
      if (!left) return {};
      const auto right = Of(*join.right.input, *join.right.plan);
      if (!right) return {};
      const auto few = std::min(left->rows, right->rows);
      // Without keys each row meets all others. That is only known well if one side is a value or a few of them.
      if (join.left_keys.empty() && few > 100) return {};
      out.rows = join.left_keys.empty() ? left->rows * right->rows : std::max(left->rows, right->rows);
      out.seconds = left->seconds + right->seconds + (left->rows * kProbedRow + right->rows * kBuiltRow) / 1e9;
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan);
      if (!right) return {};
      out.rows = left->rows + right->rows;
      out.seconds = left->seconds + right->seconds + (input.set_op->kind == SetKind::UnionAll ? 0 : out.rows * kGroupedRow / 1e9);
    } else {
      return {};
    }
    std::vector<const BoundPlan*> stages;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
    while (!stages.empty()) {
      const auto* stage = stages.back();
      stages.pop_back();
      if (!Step(*stage, OnlyFirstRows(*stage, stages.empty() ? nullptr : stages.back()), out)) return {};
    }
    return out;
  }

 private:
  // Whether of the rows of a step only the first ones are asked for, by itself or by the next one.
  static bool OnlyFirstRows(const BoundPlan& stage, const BoundPlan* next) {
    return stage.row_limit || (next && next->row_limit && next->order.empty() && !next->aggregate && next->predicates.empty());
  }
  // The step that sorts the rows of the scan, if only the first ones are asked for. The other columns are then read for few rows.
  static const BoundPlan* BestRowsOf(const BoundPlan& plan, const BoundPlan& lowest) {
    if (lowest.aggregate || lowest.distinct != BoundPlan::Distinct::None || lowest.ExtendsRows()) return nullptr;
    const BoundPlan* above = nullptr;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if ((stage->upstream.get() == &lowest || stage == &lowest) && !stage->order.empty() && OnlyFirstRows(*stage, above)) return stage;
      above = stage;
    }
    return nullptr;
  }

  std::optional<Part> Scan(const Input& input, const BoundPlan& plan, const BoundPlan* best) {
    const auto width = input.schema.fields.size();
    std::vector<bool> read(width, false);
    const auto mark = [&](const BoundExpr& e) { Each(e, [&](const BoundExpr& op) { if (op.op == Op::Column) read[op.column] = true; }); };
    for (const auto& e : plan.predicates) mark(*e);
    if (best) {
      for (const auto& key : best->order) if (key.column < plan.values.size()) mark(*plan.values[key.column]);
    } else {
      for (const auto* list : {&plan.keys, &plan.values}) for (const auto& e : *list) mark(*e);
    }
    std::vector<size_t> columns;
    for (size_t c = 0; c < width; ++c) if (read[c]) columns.push_back(c);
    const auto costs = input.scan->CostsOf(columns);
    if (!costs) return {};
    double left = 1;
    if (!plan.predicates.empty())
      if (const auto known = input.scan->EstimateScan(plan.predicates, std::vector<bool>(width, false)); known && known->total_rows)
        left = static_cast<double>(known->surviving_rows) / static_cast<double>(known->total_rows);
    Part out{costs->rows * left, 0, std::vector<double>(width, 0)};
    for (size_t i = 0; i < columns.size(); ++i) {
      out.seconds += costs->columns[i].bytes * left * kByte / 1e9;
      if (input.schema.fields[columns[i]].type.has_byte_offsets() && costs->rows) out.text[columns[i]] = costs->columns[i].plain / costs->rows;
    }
    return out;
  }

  // By the offsets of some batches.
  static std::vector<double> Texts(const Table& table) {
    const auto& fields = table.schema().fields;
    const auto& batches = table.batches();
    std::vector<double> text(fields.size(), 0);
    const auto step = std::max<size_t>(1, batches.size() / 4);
    for (size_t c = 0; c < fields.size(); ++c) {
      if (!fields[c].type.has_byte_offsets()) continue;
      double bytes = 0, rows = 0;
      for (size_t b = 0; b < batches.size(); b += step) {
        const auto count = batches[b].num_rows();
        if (!count) continue;
        const auto& column = Columns(batches[b])[c];
        bytes += static_cast<double>(StringOffset(column, column.offset + count) - StringOffset(column, column.offset));
        rows += static_cast<double>(count);
      }
      if (rows) text[c] = bytes / rows;
    }
    return text;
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

  bool Step(const BoundPlan& stage, bool only_first, Part& part) {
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
    part.seconds += part.rows * each / 1e9;
    if (stage.single_row || (stage.aggregate && stage.keys.empty())) part.rows = 1;
    if (stage.row_limit) part.rows = std::min(part.rows, static_cast<double>(*stage.row_limit));
    part.text.clear();
    return exprs_left_ > 0;
  }

  // Expressions and plans can share parts. To count must not take longer than the threads save.
  size_t parts_left_ = 256, exprs_left_ = 16384;
};
}  // namespace

std::size_t WorthThreads(double seconds, std::size_t threads, std::size_t cores) {
  if (threads <= kFewestThreads) return threads;
  constexpr double kSecondsPerThread = 0.0008, kSecondThread = 0.2;
  // With n threads a query takes seconds / n + n * kSecondsPerThread, which is least here:
  auto best = std::sqrt(seconds / kSecondsPerThread);
  const auto all = static_cast<double>(threads), real = static_cast<double>(cores ? std::min(cores, threads) : threads);
  if (best > real) best = std::max(real, real + (std::sqrt(kSecondThread * seconds / kSecondsPerThread) - real) / kSecondThread);
  return static_cast<std::size_t>(std::clamp(best, static_cast<double>(kFewestThreads), all));
}

std::optional<double> EstimateSeconds(const QueryData& query) {
  const auto part = Work().Of(*query.input, *query.plan);
  return part ? std::optional(part->seconds) : std::nullopt;
}
}  // namespace quixote::detail
