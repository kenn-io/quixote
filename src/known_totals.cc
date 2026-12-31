// SPDX-License-Identifier: MIT
#include "known_totals.h"
#include "column_pruning.h"
#include "kernels.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "query.h"
#include "scan_predicate.h"
#include "scan.h"
#include "stack_guard.h"
#include <algorithm>
#include <memory_resource>
#include <optional>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

const BoundPlan& Bottom(const BoundPlan& plan) {
  const auto* stage = &plan;
  while (stage->upstream) stage = stage->upstream.get();
  return *stage;
}

bool IsUnionAll(const Input& input) { return input.set_op && input.set_op->kind == SetKind::UnionAll; }

// Whether the stage only tests its rows, and computes columns from each of them or a total from all.
bool IsPlain(const BoundPlan& stage) {
  return !stage.ExtendsRows() && !stage.single_row && !stage.row_limit && stage.order.empty() && stage.keys.empty() &&
      stage.distinct == BoundPlan::Distinct::None && !stage.upstream && !stage.emit_row_position;
}
bool OnlySelects(const BoundPlan& stage) { return IsPlain(stage) && !stage.aggregate; }

ExprPtr ColumnAt(const Field& field, size_t column) {
  return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, column});
}

// All columns as they are. Without a look at their names: a scan can have several parts of one struct, and all have its name.
std::shared_ptr<BoundPlan> AllOf(const Schema& schema) {
  auto plan = std::make_shared<BoundPlan>(BoundPlan{schema});
  for (size_t c = 0; c < schema.fields.size(); ++c) plan->values.push_back(ColumnAt(schema.fields[c], c));
  return plan;
}

// The only column that the operand of an aggregate reads, if the operand rises or falls with it and has a value where the
// column has one.
std::optional<size_t> ColumnOf(const BoundExpr& operand) {
  if (operand.op != Op::Column && !Direction(operand)) return {};
  size_t column = 0;
  VisitColumnRefs(operand, [&](size_t c) { column = c; });
  return column;
}

// Computes an expression without columns. Null if that fails, `is_null` if it has no value.
ExprPtr Compute(const BoundExpr& expr, bool& is_null) try {
  std::pmr::monotonic_buffer_resource memory;
  KernelScratch scratch(&memory);
  const auto v = Evaluate(scratch, expr, {}, 0, 1, {});
  if (FirstError(v, {}, 1, {}, false)) return nullptr;
  auto out = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, expr.type, false});
  const auto text = expr.type.has_byte_offsets() ? ReadString(v, 0) : std::nullopt;
  if ((is_null = !IsValid(v, 0) || (expr.type.has_byte_offsets() && !text))) return nullptr;
  if (text) out->text = *text;
  else if (expr.type.id() == TypeId::Decimal128) out->decimal = ReadLane(v, 0);
  else out->value = Lane64(ReadLane(v, 0), expr.type);
  return out;
} catch (const EngineError& error) {
  if (error.code() == ErrorCode::Cancelled) throw;
  return nullptr;
}

bool Less(const BoundExpr& a, const BoundExpr& b) {
  if (a.type.has_byte_offsets()) return a.text < b.text;
  if (a.type.is_floating()) return FloatCompare(FloatValue(a.value, a.type), FloatValue(b.value, b.type)) < 0;
  return LiteralNumber(a) < LiteralNumber(b);
}

// What is known of an aggregate for rows that nobody reads for it.
struct Known {
  uint64_t count = 0;
  ExprPtr extreme;  // The least or the greatest value, or null if there is none.
  void Add(const Known& other, Op op) {
    count += other.count;
    if (other.extreme && (!extreme || (op == Op::Min ? Less(*other.extreme, *extreme) : Less(*extreme, *other.extreme)))) extreme = other.extreme;
  }
};

// One total over a file, or over a UNION ALL.
class Total {
 public:
  Total(const BoundPlan& stage, TreePtr<Input> input)
      : stage_(stage), source_(std::move(input)), input_(*source_), asks_(stage.values.size()), known_(stage.values.size()) {}

  // The same total, computed from what is left to read. Nothing if that is all.
  std::optional<JoinChild> Reduce() {
    if (!Asks()) return {};
    std::vector<ExprPtr> columns;
    for (size_t c = 0; c < input_.schema.fields.size(); ++c) columns.push_back(ColumnAt(input_.schema.fields[c], c));
    const auto all = AllOf(input_.schema);
    if (input_.scan) {
      LookAt({source_, all}, columns);
      // The scan does it by itself.
      if (parts_.front().gone) return {};
    } else {
      Look({source_, all}, columns);
    }
    if (std::ranges::none_of(parts_, [](const auto& part) { return part.gone || std::ranges::find(part.known, true) != part.known.end(); })) return {};
    return Build(columns);
  }

 private:
  // One file of the union, or something else in it.
  struct Part {
    bool gone = false;        // Nobody needs its rows.
    std::vector<bool> known;  // If it stays, the columns of the input that nobody has to read here.
  };

  // Whether an aggregate asks for something that metadata can tell, of a column that nothing else reads.
  bool Asks() {
    if (!stage_.aggregate || !IsPlain(stage_) || (!input_.scan && !IsUnionAll(input_))) return false;
    read_.resize(input_.schema.fields.size());
    const auto reads = [&](const ExprPtr& expr) { VisitColumnRefs(*expr, [&](size_t c) { read_[c] = true; }); };
    bool any = false;
    for (size_t v = 0; v < asks_.size(); ++v) {
      const auto& value = *stage_.values[v];
      if (value.op == Op::CountRows) continue;
      const bool extreme = value.op == Op::Min || value.op == Op::Max;
      if ((value.op == Op::Count || (extreme && value.type != Type::Boolean && !value.type.is_nested()))) asks_[v] = ColumnOf(*value.left);
      any = any || asks_[v];
      if (asks_[v]) continue;
      reads(stage_.values[v]);
      needs_rows_ = true;
    }
    for (const auto& predicate : stage_.predicates) reads(predicate);
    return any || !needs_rows_;
  }

  // Goes through the parts of a union in their order. `columns` are those of the input, computed from the output of `part`.
  void Look(const JoinChild& part, const std::vector<ExprPtr>& columns) {
    CheckStack();
    if (!Splits(part)) return LookAt(part, columns);
    const auto own = Through(*part.plan, columns);
    Look(part.input->set_op->left, own);
    Look(part.input->set_op->right, own);
  }
  static bool Splits(const JoinChild& part) { return IsUnionAll(*part.input) && OnlySelects(*part.plan) && part.plan->predicates.empty(); }
  static std::vector<ExprPtr> Through(const BoundPlan& plan, const std::vector<ExprPtr>& columns) {
    ExprCopies copies;
    std::vector<ExprPtr> out;
    for (const auto& column : columns) out.push_back(ReplaceColumns(column, plan.values, false, copies));
    return out;
  }

  void LookAt(const JoinChild& from, const std::vector<ExprPtr>& columns) {
    auto& part = parts_.emplace_back();
    part.known.resize(columns.size());
    if (!from.input->scan || !OnlySelects(*from.plan)) return;
    const auto own = Through(*from.plan, columns);
    ExprCopies copies;
    std::vector<ExprPtr> operands(asks_.size());
    std::vector<std::pair<size_t, SummaryNeed>> needs;
    std::vector<size_t> need_of(asks_.size(), SIZE_MAX);
    for (size_t v = 0; v < asks_.size(); ++v) {
      if (!asks_[v]) continue;
      auto operand = ReplaceColumns(stage_.values[v]->left, own, false, copies);
      bool constant = !CanFailOnAnyRow(*operand);
      VisitColumnRefs(*operand, [&](size_t) { constant = false; });
      if (!constant) {
        const auto column = ColumnOf(*operand);
        // Metadata leave out NaN, which is the greatest value here.
        if (!column || (stage_.values[v]->op != Op::Count && from.input->schema.fields[*column].type.is_floating())) continue;
        auto need = std::ranges::find(needs, *column, &std::pair<size_t, SummaryNeed>::first);
        if (need == needs.end()) need = needs.insert(needs.end(), {*column, {}});
        (stage_.values[v]->op == Op::Count ? need->second.count : need->second.extremes) = true;
        need_of[v] = static_cast<size_t>(need - needs.begin());
      }
      operands[v] = std::move(operand);
    }
    const bool asks = std::ranges::any_of(asks_, [](const auto& column) { return column.has_value(); });
    if (asks && std::ranges::none_of(operands, [](const auto& operand) { return bool(operand); })) return;
    if (!from.plan->predicates.empty() || !stage_.predicates.empty()) {
      auto conditions = *from.plan;
      for (const auto& predicate : stage_.predicates) conditions.predicates.push_back(ReplaceColumns(predicate, own, false, copies));
      SplitScanConjunctions(conditions);
      from.input->scan->DropSettled(conditions.predicates);
      if (!conditions.predicates.empty()) return;
    }
    const auto totals = from.input->scan->Totals(needs);
    if (!totals) return;

    std::vector<std::optional<Known>> found(asks_.size());
    for (size_t v = 0; v < asks_.size(); ++v)
      if (operands[v]) found[v] = Find(stage_.values[v]->op, *operands[v], totals->rows, need_of[v] == SIZE_MAX ? nullptr : &totals->columns[need_of[v]]);
    part.gone = !needs_rows_;
    for (size_t v = 0; v < asks_.size(); ++v) if (asks_[v] && !found[v]) part.gone = false;
    // In a part that stays, a column goes if nothing else reads it and all who ask for it have their answer.
    if (!part.gone) {
      for (const auto& column : asks_) if (column) part.known[*column] = !read_[*column];
      for (size_t v = 0; v < asks_.size(); ++v) if (asks_[v] && !found[v]) part.known[*asks_[v]] = false;
    }
    for (size_t v = 0; v < asks_.size(); ++v) {
      if (asks_[v] && (part.gone || part.known[*asks_[v]])) known_[v].Add(*found[v], stage_.values[v]->op);
      if (part.gone && stage_.values[v]->op == Op::CountRows) known_[v].count += totals->rows;
    }
  }

  // Nothing if the metadata do not say it. `column` is what they say of the one that the operand reads, if there is one.
  static std::optional<Known> Find(Op op, const BoundExpr& operand, uint64_t rows, const std::optional<ColumnTotals>* column) {
    Known out;
    if (column && !*column) return {};
    const auto compute = [&](const BoundExpr& expr) {
      if (expr.type.is_nested()) return false;
      bool is_null = false;
      out.extreme = Compute(expr, is_null);
      return out.extreme || is_null;
    };
    if (!column) {  // Each row has the same.
      if (!compute(operand)) return {};
      if (!rows) out.extreme.reset();
      if (op == Op::Count) out.count = out.extreme ? rows : 0;
      return out;
    }
    if (op == Op::Count) {
      out.count = (*column)->present;
      return out;
    }
    const auto direction = operand.op == Op::Column ? 1 : Direction(operand);
    const auto& end = (op == Op::Min) == (direction > 0) ? (*column)->least : (*column)->greatest;
    if (!end) return out;
    if (operand.op == Op::Column) {
      out.extreme = end;
      return out;
    }
    std::vector<ExprPtr> values(*ColumnOf(operand) + 1);
    values.back() = end;
    ExprCopies copies;
    const auto whole = std::make_shared<const BoundExpr>(operand);
    if (!compute(*ReplaceColumns(whole, values, false, copies))) return {};
    return out;
  }

  // The part of the union with these columns only, or nothing if none of its files is left. Goes the same way as Look.
  std::optional<JoinChild> Rest(const JoinChild& part, const std::vector<ExprPtr>& columns, const std::vector<size_t>& wanted, const Schema& schema, size_t& next) const {
    CheckStack();
    if (Splits(part)) {
      const auto own = Through(*part.plan, columns);
      auto left = Rest(part.input->set_op->left, own, wanted, schema, next);
      auto right = Rest(part.input->set_op->right, own, wanted, schema, next);
      if (!left || !right) return left ? std::move(left) : std::move(right);
      return JoinChild{std::make_shared<Input>(schema, std::make_shared<const SetPlan>(std::move(*left), std::move(*right), SetKind::UnionAll)),
                       AllOf(schema)};
    }
    const auto& seen = parts_[next++];
    if (seen.gone) return {};
    const bool simple = OnlySelects(*part.plan);
    auto plan = simple ? std::make_shared<BoundPlan>(*part.plan) : AllOf(part.plan->schema);
    if (!simple) plan->upstream = part.plan;
    const auto own = simple ? Through(*part.plan, columns) : columns;
    plan->schema = schema;
    plan->values.clear();
    for (size_t i = 0; i < wanted.size(); ++i)
      plan->values.push_back(seen.known[wanted[i]] ? std::make_shared<const BoundExpr>(BoundExpr{Op::TypedNull, schema.fields[i].type, true}) : own[wanted[i]]);
    return JoinChild{part.input, std::move(plan)};
  }

  JoinChild Build(const std::vector<ExprPtr>& columns) const {
    const bool all_gone = std::ranges::all_of(parts_, &Part::gone);
    // What some rows still have to be read for. If there are none, the total of no rows says the rest.
    std::vector<size_t> left;
    std::vector<bool> can_be_null(columns.size());
    for (size_t v = 0; v < asks_.size(); ++v)
      if (all_gone || !asks_[v] || !std::ranges::all_of(parts_, [&](const auto& part) { return part.gone || part.known[*asks_[v]]; })) left.push_back(v);
    for (const auto& part : parts_) for (size_t c = 0; c < columns.size(); ++c) if (part.known[c]) can_be_null[c] = true;

    BoundPlan total = stage_;
    total.values.clear();
    total.schema.fields.clear();
    for (const auto v : left) {
      auto value = stage_.values[v];
      if (asks_[v] && can_be_null[*asks_[v]]) {
        std::vector<ExprPtr> nullable(columns);
        auto column = std::make_shared<BoundExpr>(*columns[*asks_[v]]);
        column->nullable = true;
        nullable[*asks_[v]] = std::move(column);
        ExprCopies copies;
        auto copy = std::make_shared<BoundExpr>(*value);
        copy->left = ReplaceColumns(value->left, nullable, true, copies);
        value = std::move(copy);
      }
      total.values.push_back(std::move(value));
      total.schema.fields.push_back(stage_.schema.fields[v]);
    }

    // The known ones come in above. A NULL from below is not less than anything, so then the known one counts.
    auto select = std::make_shared<BoundPlan>(BoundPlan{stage_.schema});
    for (size_t v = 0, at = 0; v < asks_.size(); ++v) {
      const bool read = at < left.size() && left[at] == v;
      const auto& field = stage_.schema.fields[v];
      const auto rows = read ? ColumnAt(field, at++) : nullptr;
      const auto op = stage_.values[v]->op;
      if (op == Op::Count || op == Op::CountRows) {
        const auto count = std::make_shared<const BoundExpr>(BoundExpr{Op::Literal, field.type, false, 0, static_cast<int64_t>(known_[v].count)});
        BoundExpr sum{Op::Add, field.type, field.nullable};
        sum.left = rows;
        sum.right = count;
        select->values.push_back(!rows ? count : known_[v].count ? std::make_shared<const BoundExpr>(std::move(sum)) : rows);
        continue;
      }
      const auto& known = known_[v].extreme;
      if (!rows || !known) {
        select->values.push_back(rows ? rows : known ? known : std::make_shared<const BoundExpr>(BoundExpr{Op::TypedNull, field.type, true}));
        continue;
      }
      BoundExpr better{Op::Less, Type::Boolean, true}, chosen{Op::IfElse, field.type, field.nullable};
      better.left = op == Op::Min ? rows : known;
      better.right = op == Op::Min ? known : rows;
      chosen.left = std::make_shared<const BoundExpr>(std::move(better));
      chosen.right = rows;
      chosen.otherwise = known;
      select->values.push_back(std::make_shared<const BoundExpr>(std::move(chosen)));
    }

    if (input_.scan) {
      select->upstream = std::make_shared<const BoundPlan>(std::move(total));
      return {source_, std::move(select)};
    }
    auto [wanted, narrowed] = Narrow(total, columns.size());
    Schema schema{{}, input_.schema.metadata};
    for (const auto c : wanted) {
      schema.fields.push_back(input_.schema.fields[c]);
      schema.fields.back().nullable |= can_be_null[c];
    }
    size_t next = 0;
    auto rest = Rest({source_, AllOf(input_.schema)}, columns, wanted, schema, next);
    if (!rest) {
      auto numbered = schema;  // A table must not have two columns with one name.
      for (size_t c = 0; c < wanted.size(); ++c) numbered.fields[c].name = std::to_string(c);
      rest = JoinChild{std::make_shared<Input>(Table::FromBatches(numbered, {})), AllOf(numbered)};
    }
    auto above = std::make_shared<BoundPlan>(*narrowed);
    // In one stage with the only file that is left, its scan can test the conditions, and answer for some of its row groups. But
    // it can leave out a row before another condition fails on it. So if there are some on both sides, none may fail.
    ExprCopies copies;
    bool together = OnlySelects(*rest->plan);
    const auto can_fail = [](const auto& condition) { return CanFailOnAnyRow(*condition); };
    if (together && !above->predicates.empty()) {
      for (auto& predicate : above->predicates) predicate = ReplaceColumns(predicate, rest->plan->values, false, copies);
      const auto& own = rest->plan->predicates;
      together = own.empty() || (std::ranges::none_of(own, can_fail) && std::ranges::none_of(above->predicates, can_fail));
    }
    if (together) {
      above->predicates.insert(above->predicates.begin(), rest->plan->predicates.begin(), rest->plan->predicates.end());
      for (auto& value : above->values) value = ReplaceColumns(value, rest->plan->values, false, copies);
    } else {
      above->predicates = narrowed->predicates;
      above->upstream = rest->plan;
    }
    select->upstream = std::move(above);
    return {std::move(rest->input), std::move(select)};
  }

  const BoundPlan& stage_;
  const TreePtr<Input> source_;
  const Input& input_;
  std::vector<std::optional<size_t>> asks_;  // For each aggregate the column of which it asks something that metadata can tell.
  std::vector<bool> read_;                   // The columns that something else reads.
  bool needs_rows_ = false;                  // Another aggregate has to see each row.
  std::vector<Part> parts_;
  std::vector<Known> known_;  // For each aggregate.
};

class Rewriter {
 public:
  JoinChild Visit(const JoinChild& part) {
    CheckStack();
    const auto input = VisitInput(part.input);
    const auto& bottom = Bottom(*part.plan);
    if (auto reduced = Total(bottom, input).Reduce()) return {std::move(reduced->input), WithBottom(part.plan, reduced->plan)};
    return {input, part.plan};
  }

 private:
  static std::shared_ptr<const BoundPlan> WithBottom(const std::shared_ptr<const BoundPlan>& plan, const std::shared_ptr<const BoundPlan>& bottom) {
    CheckStack();
    if (!plan->upstream) return bottom;
    auto copy = std::make_shared<BoundPlan>(*plan);
    copy->upstream = WithBottom(plan->upstream, bottom);
    return copy;
  }

  static bool Differs(const JoinChild& a, const JoinChild& b) { return a.input != b.input || a.plan != b.plan; }

  TreePtr<Input> VisitInput(const TreePtr<Input>& input) {
    if (!input->join && !input->set_op) return input;
    // Readers that compute a part again, each for itself, have it as one input here.
    if (const auto done = done_.find(input.get()); done != done_.end()) return done->second.second;
    TreePtr<Input> out = input;
    if (const auto* join = input->join.get()) {
      auto left = Visit(join->left), right = Visit(join->right);
      if (Differs(left, join->left) || Differs(right, join->right)) {
        auto plan = std::make_shared<JoinPlan>(*join);
        plan->left = std::move(left);
        plan->right = std::move(right);
        out = std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
      }
    } else {
      const auto& both = *input->set_op;
      auto left = Visit(both.left), right = Visit(both.right);
      if (Differs(left, both.left) || Differs(right, both.right))
        out = std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), both.kind));
    }
    done_.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
};

// Whether a stage right above a file or a UNION ALL is a total. Most plans have none.
bool HasTotal(const JoinChild& part) {
  CheckStack();
  const auto& bottom = Bottom(*part.plan);
  if (bottom.aggregate && bottom.keys.empty() && (part.input->scan || IsUnionAll(*part.input))) return true;
  if (const auto* join = part.input->join.get()) return HasTotal(join->left) || HasTotal(join->right);
  return part.input->set_op && (HasTotal(part.input->set_op->left) || HasTotal(part.input->set_op->right));
}
}  // namespace

void TakeKnownTotals(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (!HasTotal(root) && std::ranges::none_of(producers, [](const auto& p) { return HasTotal({p.input, p.plan}); })) return;
  Rewriter rewriter;
  root = rewriter.Visit(root);
  for (auto& producer : producers) {
    auto part = rewriter.Visit({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}
}  // namespace quixote::detail
