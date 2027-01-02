// SPDX-License-Identifier: MIT
#include "sql/join_order.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression.h"
#include "query.h"
#include "scan.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include "sql/cardinality.h"

namespace quixote::sql {

bool IsNonThrowingBound(const std::vector<ColumnRef>& cols, const Expr& expr, detail::Overflow overflow) {
  const auto sc = ColumnsFor(cols, expr);
  auto plan = detail::BindFilter(detail::BindInput(sc), expr);
  return std::ranges::all_of(plan.predicates, [&](const auto& p) {
    return p && detail::IsNonThrowingScanExpr(*p, overflow);
  });
}

bool ComputesText(const std::vector<ColumnRef>& cols, const Expr& expr) {
  const auto sc = ColumnsFor(cols, expr);
  const auto computes = [](const auto& self, const detail::BoundExpr& e) -> bool {
    detail::CheckStack();
    if (e.type.has_byte_offsets() && e.op != detail::Op::Column && e.op != detail::Op::Literal && e.op != detail::Op::TypedNull) return true;
    return (e.left && self(self, *e.left)) || (e.right && self(self, *e.right)) || (e.otherwise && self(self, *e.otherwise)) ||
           std::ranges::any_of(e.fields, [&](const auto& field) { return self(self, *field); });
  };
  const auto plan = detail::BindFilter(detail::BindInput(sc), expr);
  return std::ranges::any_of(plan.predicates, [&](const auto& p) { return computes(computes, *p); });
}

bool IsNonThrowingScalarBound(const std::vector<ColumnRef>& cols, const Expr& expr, detail::Overflow overflow) {
  const auto sc = ColumnsFor(cols, expr);
  auto plan = detail::BindSelect(detail::BindInput(sc), {expr});
  return plan.values.size() == 1 && plan.values[0] && detail::IsNonThrowingScanExpr(*plan.values[0], overflow);
}

std::pair<Expr, Expr> LookUpKeys(const std::vector<ColumnRef>& left_cols, Expr left, const std::vector<ColumnRef>& right_cols, Expr right) {
  const auto leaves_type = [](const std::vector<ColumnRef>& cols, const Expr& key) {
    if (detail::ExprAccess::Get(key).op != detail::Op::LookUpKey) return false;
    const auto sc = ColumnsFor(cols, key);
    return detail::BindSelect(detail::BindInput(sc), {key}).values[0]->op == detail::Op::LookUpKey;
  };
  auto l = detail::ExprAccess::LookUpKey(left), r = detail::ExprAccess::LookUpKey(right);
  // Two rows can have the same number outside of the type. Then only the error is right.
  if (leaves_type(left_cols, l) && leaves_type(right_cols, r)) return {std::move(left), std::move(right)};
  return {std::move(l), std::move(r)};
}

bool CanSafelyPushFilterOntoLeaf(const Query& query) {
  const auto& data = detail::QueryAccess::Data(query);
  if (!data.filter && !data.plan) return false;
  const auto& plan = *data.Plan();
  // BindFilter stages a new downstream stage above aggregate/limit/sort/single_row plans,
  // so existing computations always finish before the new filter executes.
  if (plan.aggregate || plan.row_limit || !plan.order.empty() || plan.single_row) {
    return true;
  }
  const auto safe = [](const auto& e) { return e && detail::IsNonThrowingScanExpr(*e, detail::Overflow::MayHide); };
  return std::ranges::all_of(plan.predicates, safe) && std::ranges::all_of(plan.values, safe);
}

namespace {
bool MayOverflow(const std::vector<std::shared_ptr<const detail::BoundExpr>>& expressions) {
  return std::ranges::any_of(expressions, [](const auto& e) { return detail::MayOverflow(*e); });
}
// The steps over a scan, with the numbers that it says its columns have. A series knows them, and so does a file with statistics. Nothing is
// known behind a step that does more than filter and compute columns.
class StepsOverScan {
 public:
  StepsOverScan(const detail::BoundPlan& last, const detail::ScanPlan& scan) : scan_(scan) {
    for (const auto* step = &last; step; step = step->upstream.get()) steps_.push_back({step, {}});
    std::ranges::reverse(steps_);
  }
  bool MayOverflow() {
    for (size_t i = 0; i < steps_.size(); ++i) {
      const auto& plan = *steps_[i].plan;
      const auto may = [&](const auto& e) { return Computes(plan) ? detail::MayOverflow(*e, Before(i)) : detail::MayOverflow(*e); };
      if (std::ranges::any_of(plan.predicates, may) || std::ranges::any_of(plan.values, may)) return true;
    }
    return false;
  }

 private:
  using Bounds = std::optional<std::pair<int64_t, int64_t>>;
  struct Step {
    const detail::BoundPlan* plan;
    std::unordered_map<size_t, Bounds> read;  // of the columns that it reads
  };
  static bool Computes(const detail::BoundPlan& plan) { return !plan.aggregate && !plan.ExtendsRows(); }
  detail::ColumnBounds Before(size_t step) {
    return [this, step](size_t column) { return Read(step, column); };
  }
  Bounds Read(size_t step, size_t column) {
    detail::CheckStack();
    if (const auto known = steps_[step].read.find(column); known != steps_[step].read.end()) return known->second;
    Bounds bounds;
    if (!step) {
      std::vector<bool> wanted(scan_.schema().fields.size());
      wanted[column] = true;
      const auto known = scan_.EstimateScan({}, wanted);
      if (known && known->columns.at(column).has_total_bounds) bounds.emplace(known->columns[column].total_min_int, known->columns[column].total_max_int);
    } else if (Computes(*steps_[step - 1].plan)) {
      bounds = detail::BoundsOf(*steps_[step - 1].plan->values[column], Before(step - 1));
    }
    return steps_[step].read.emplace(column, bounds).first->second;
  }

  const detail::ScanPlan& scan_;
  std::vector<Step> steps_;
};
// Whether an integer can overflow anywhere in a query. A recursion, and a part that several readers share, count as if it could. A time to which an
// interval is added does not count: many views have one, and it only leaves its type far outside of the times that data has.
bool MayOverflow(const detail::JoinChild& part, std::unordered_set<const detail::Input*>& seen) {
  detail::CheckStack();
  detail::ChargePlanWork();
  for (const auto* plan = part.plan.get(); plan; plan = plan->upstream.get()) {
    if (!MayOverflow(plan->predicates) && !MayOverflow(plan->values)) continue;
    if (!part.input || !part.input->scan || StepsOverScan(*part.plan, *part.input->scan).MayOverflow()) return true;
    break;
  }
  if (!part.input || !seen.insert(part.input.get()).second) return false;
  if (part.input->iterate || part.input->shared) return true;
  if (const auto& join = part.input->join)
    return (join->filter && MayOverflow(join->filter->predicates)) || MayOverflow(join->left, seen) || MayOverflow(join->right, seen);
  const auto& set_op = part.input->set_op;
  return set_op && (MayOverflow(set_op->left, seen) || MayOverflow(set_op->right, seen));
}
bool MayOverflow(const Query& query) {
  const auto& data = detail::QueryAccess::Data(query);
  std::unordered_set<const detail::Input*> seen;
  return MayOverflow({data.input, data.Plan()}, seen);
}
bool MayOverflow(const std::vector<ColumnRef>& cols, const Expr& expr) {
  return MayOverflow(detail::BindSelect(detail::BindInput(ColumnsFor(cols, expr)), {expr}).values);
}
bool StepCanFail(const detail::BoundPlan& step) {
  using detail::Op;
  const auto safe = [](const auto& e) { return detail::IsNonThrowingScanExpr(*e, detail::Overflow::MayHide); };
  const auto safe_value = [&](const auto& e) {
    const bool reduces = e->op == Op::CountRows || e->op == Op::Count || e->op == Op::Min || e->op == Op::Max || e->op == Op::AnyValue;
    return reduces ? !e->right && !e->otherwise && e->fields.empty() && (!e->left || safe(e->left)) : safe(e);
  };
  return step.single_row || step.ExtendsRows() || !std::ranges::all_of(step.predicates, safe) || !std::ranges::all_of(step.keys, safe) ||
         !std::ranges::all_of(step.values, safe_value);
}
bool CanFailInside(const detail::JoinChild& part, std::unordered_set<const detail::Input*>& seen) {
  detail::CheckStack();
  detail::ChargePlanWork();
  for (const auto* plan = part.plan.get(); plan; plan = plan->upstream.get())
    if (StepCanFail(*plan)) return true;
  if (!part.input || !seen.insert(part.input.get()).second) return false;
  if (part.input->iterate || part.input->shared) return true;
  if (const auto& join = part.input->join)
    return (join->filter && StepCanFail(*join->filter)) || join->one_partner || CanFailInside(join->left, seen) || CanFailInside(join->right, seen);
  const auto& set_op = part.input->set_op;
  return set_op && (CanFailInside(set_op->left, seen) || CanFailInside(set_op->right, seen));
}
}  // namespace

bool CanFailInside(const Query& query) {
  const auto& data = detail::QueryAccess::Data(query);
  std::unordered_set<const detail::Input*> seen;
  return CanFailInside({data.input, data.Plan()}, seen);
}

JoinFreedom FreedomOf(PlannerState& st, const std::vector<MultiLeafPred>& multi, const std::vector<ExprAst>& with_subqueries,
                      const std::vector<Relation>& leaves) {
  std::vector<ColumnRef> combined;
  for (const auto& leaf : leaves) {
    combined.insert(combined.end(), leaf.columns.begin(), leaf.columns.end());
  }
  // Another order or size of the sides can make the query compute an integer for a row that the keys of a join dropped before: one in a
  // table, in a key, or in front of IN.
  const auto may_overflow = [&] {
    const auto in = [&](const ExprAst& ast) { return MayOverflow(combined, BindExpr(st, ast, combined).expr); };
    return std::ranges::any_of(leaves, [](const auto& leaf) { return MayOverflow(leaf.query); }) ||
           std::ranges::any_of(multi, [&](const auto& pi) { return !pi.synthetic_key_only && in(pi.ast); }) ||
           std::ranges::any_of(with_subqueries, [&](const auto& p) {
             return p.kind == ExprKind::InSubquery && p.args.size() == 1 && p.args[0].kind != ExprKind::Tuple && !ContainsSubquery(p.args[0]) && in(p.args[0]);
           });
  };
  auto freedom = JoinFreedom::All;
  bool asked = false;  // It looks at the whole query, so it must not do that for each of many conditions.
  for (const auto& pi : multi) {
    if (pi.synthetic_key_only) continue;
    auto pb = CoerceTo(st, BindExpr(st, pi.ast, combined, nullptr, nullptr, Type::Boolean),
                       Type::Boolean, pi.ast.pos);
    const auto plan = detail::BindFilter(detail::BindInput(ColumnsFor(combined, pb.expr)), pb.expr);
    if (std::ranges::all_of(plan.predicates, [](const auto& p) { return p && detail::IsNonThrowingScanExpr(*p, detail::Overflow::MayHide); })) continue;
    if (!std::exchange(asked, true) && may_overflow()) return JoinFreedom::None;
    // A text of upper() that takes more than 2 GiB is no reason to keep an order. A time plus an interval is one, although it fails only
    // far out, too: it mostly stands in a range of times, and the cost of another order does not know how few rows meet that.
    if (std::ranges::any_of(plan.predicates, [](const auto& p) { return !p || detail::CanFailOnAnyRow(*p, detail::Overflow::MayHide); }))
      freedom = JoinFreedom::Filters;
  }
  return freedom;
}

bool KeepLeft(const PlannerState& st, const Query& left, const Query& right, JoinType type,
              const std::vector<ColumnRef>& both, const std::optional<Expr>& condition) {
  if (st.inferred_params || !(EstimateCardinality(left) < EstimateCardinality(right))) return false;
  if (!condition || IsNonThrowingBound(both, *condition, detail::Overflow::MayHide)) return true;
  switch (type) {
    // Every row of `left` comes out, so nothing drops one before it is computed.
    case JoinType::Left: case JoinType::Full: case JoinType::Cross: return true;
    case JoinType::Inner: case JoinType::Right: return !MayOverflow(left);
    default: return false;
  }
}

JoinType FlipJoinType(JoinType type) {
  switch (type) {
    case JoinType::Left: return JoinType::Right;
    case JoinType::Right: return JoinType::Left;
    case JoinType::LeftSemi: return JoinType::RightSemi;
    case JoinType::RightSemi: return JoinType::LeftSemi;
    case JoinType::LeftAnti: return JoinType::RightAnti;
    case JoinType::RightAnti: return JoinType::LeftAnti;
    case JoinType::Inner:
    case JoinType::Full:
    case JoinType::Cross:
      return type;
  }
  return type;
}

namespace {

ExprAst MakePhysicalColAst(const ColumnRef& col, Position pos) {
  ExprAst ast;
  ast.kind = ExprKind::Column;
  ast.pos = pos;
  ast.qualifier = col.qualifier;
  ast.text = col.name;
  ast.physical = col.physical;
  return ast;
}

// Resolves a bare Column AST uniquely to one (leaf_idx, col_ref_idx) across all leaves.
// Returns std::nullopt if not a Column, unknown, or ambiguous across multiple columns/leaves.
struct ResolvedLeafCol {
  size_t leaf = 0;
  size_t col_idx = 0;
};

std::optional<ResolvedLeafCol> ResolveUniqueLeafColumn(const ExprAst& ast,
                                                       const std::vector<Relation>& leaves) {
  if (ast.kind != ExprKind::Column) return std::nullopt;
  if (!ast.physical.empty()) {
    for (size_t i = 0; i < leaves.size(); ++i) {
      for (size_t j = 0; j < leaves[i].columns.size(); ++j) {
        if (leaves[i].columns[j].physical == ast.physical) {
          return ResolvedLeafCol{i, j};
        }
      }
    }
    return std::nullopt;
  }
  const auto fq = detail::FoldAscii(ast.qualifier);
  const auto fn = detail::FoldAscii(ast.text);
  std::optional<ResolvedLeafCol> found;
  for (size_t i = 0; i < leaves.size(); ++i) {
    for (size_t j = 0; j < leaves[i].columns.size(); ++j) {
      const auto& c = leaves[i].columns[j];
      if (c.hidden && fq.empty()) continue;
      if (c.folded_name == fn && (fq.empty() || c.folded_qualifier == fq)) {
        if (found) return std::nullopt;  // ambiguous
        found = ResolvedLeafCol{i, j};
      }
    }
  }
  return found;
}

using Range = ValueRange;

struct EquivMember {
  size_t leaf = 0;
  size_t col_idx = 0;
  std::optional<double> ndv;
  std::optional<Range> range;
  bool repeats = false;  // Whether neighbours often have the same value, see QueryStats::col_run.
};

struct LookupFilter {
  Query query;
  std::string key;
  size_t leaf;
  double rows;
};

struct EquivClass {
  std::vector<EquivMember> members;  // at most 1 canonical member per leaf
  uint32_t leaf_mask = 0;            // valid when leaves.size() <= 32
  bool counted = false;              // Whether somebody has counted the values of a member.
  Position pos{};
  std::optional<LookupFilter> lookup;
};

struct DirectEq {
  size_t pred_idx = 0;
  uint32_t lhs_mask = 0;
  uint32_t rhs_mask = 0;
  std::optional<ResolvedLeafCol> lhs, rhs;  // Where a side is a plain column.
  std::optional<double> lhs_ndv;
  std::optional<double> rhs_ndv;
  bool counted = false;  // Of either side, as in EquivClass.
};

struct ResidualInfo {
  size_t pred_idx = 0;
  uint32_t deps_mask = 0;
};

struct JoinTreeNode {
  bool is_leaf = true;
  size_t leaf_idx = 0;
  int left = -1;   // probe side
  int right = -1;  // build side
  double rows = 0.0;
  double base_rows = 0.0;
  double cost = 0.0;
  bool has_parquet_probe = false;
  bool repeatable = false;
  std::set<size_t> leaf_set;
};

constexpr double kBuildCost = 4.0;
constexpr double kProbeCost = 1.0;
// A lookup takes longer the more rows are kept: the table no longer fits into the caches. Measured, that grows about with the square
// root of the rows, and by more than this. But a steeper cost outweighs how many rows each join leaves, which the planner only
// guesses. With twice of it, one of 99 queries took four times as long.
constexpr double kLookupGrowth = 0.001;
constexpr double kMostLookup = 3.0;
constexpr double kOutputCost = 0.5;
// Of a table in memory whose keys are close together, such as numbers from 1 on. The join then has an array with a place for
// each key, and no hash table. With 200,000 rows, that takes a seventh of the cycles. This is no lower all the same: with 1,
// twelve queries of TPC-H got another order, and took 13 % more cycles together.
constexpr double kArrayBuildCost = 2.0;
constexpr double kMaxArrayBytes = 4 << 20;
constexpr double kResidualSel = 0.5;
constexpr double kUnknownValues = 10.0;
constexpr double kMaxPlanMetric = 1e300;
constexpr size_t kMaxDpccpLeaves = 12;
constexpr double kSaferOrder = 1.25;
// So many pairs of joins are compared a second time at most. Nine tables with one common key have 9,330, and planning them
// again takes 2 ms. Twelve have 261,625.
constexpr size_t kMaxPairsTwice = 10000;

double SafeMul(double a, double b) {
  if (a <= 0.0 || b <= 0.0) return 0.0;
  if (!std::isfinite(a) || !std::isfinite(b)) return kMaxPlanMetric;
  if (a > kMaxPlanMetric / b) return kMaxPlanMetric;
  return a * b;
}

double SafeAdd(double a, double b) {
  if (!std::isfinite(a) || !std::isfinite(b)) return kMaxPlanMetric;
  const double sum = a + b;
  return std::isfinite(sum) ? std::min(kMaxPlanMetric, sum) : kMaxPlanMetric;
}

double ComputeJoinStepCost(double probe_rows, bool probe_is_parquet,
                           double build_rows, double out_rows, double build_cost = kBuildCost) {
  double probe_factor = std::min(kMostLookup, 1.0 + kLookupGrowth * std::sqrt(build_rows));
  if (probe_is_parquet && probe_rows > 0.0 && std::isfinite(probe_rows)) {
    const double sel = std::isfinite(out_rows) ? std::clamp(out_rows / probe_rows, 0.0, 1.0) : 1.0;
    // The scan drops most rows without a partner by itself, and few are looked up. So it hardly matters how many are kept.
    probe_factor = (0.5 + 0.5 * sel) * 0.99;
  }
  const double build_part = SafeMul(build_cost, build_rows);
  const double probe_part = SafeMul(kProbeCost * probe_factor, probe_rows);
  const double out_part = SafeMul(kOutputCost, out_rows);
  return SafeAdd(SafeAdd(build_part, probe_part), out_part);
}

bool IsSubsetSet(const std::set<size_t>& sub, const std::set<size_t>& sup) {
  for (size_t x : sub) {
    if (!sup.count(x)) return false;
  }
  return true;
}

bool HasOverlapSet(const std::set<size_t>& a, const std::set<size_t>& b) {
  for (size_t x : a) {
    if (b.count(x)) return true;
  }
  return false;
}

// Whether different values of a type stay different where a join compares them with those of the other type.
bool StayDistinct(Type type, Type other) {
  return type == other || (type.integer_bits() && other.integer_bits() && type.is_unsigned_integer() == other.is_unsigned_integer());
}

// Where the column of a leaf's ColumnRef is in the schema of its query, or SIZE_MAX.
size_t LeafField(const Relation& leaf, size_t col_idx) {
  if (col_idx >= leaf.columns.size()) return SIZE_MAX;
  const auto& fields = detail::QueryAccess::OutputSchema(leaf.query).fields;
  const auto field = std::ranges::find(fields, leaf.columns[col_idx].physical, &Field::name);
  return field == fields.end() ? SIZE_MAX : field - fields.begin();
}

std::optional<double> LookupLeafColNdv(const Relation& leaf, const QueryStats& stats, size_t col_idx) {
  const auto field = LeafField(leaf, col_idx);
  return field < stats.col_ndv.size() ? stats.col_ndv[field] : std::nullopt;
}

std::optional<double> LookupLeafColMost(const Relation& leaf, const QueryStats& stats, size_t col_idx) {
  const auto field = LeafField(leaf, col_idx);
  return field < stats.col_most.size() ? stats.col_most[field] : std::nullopt;
}

std::optional<Range> LookupLeafColRange(const Relation& leaf, const QueryStats& stats, size_t col_idx) {
  const auto field = LeafField(leaf, col_idx);
  return field < stats.col_range.size() ? stats.col_range[field] : std::nullopt;
}

// Whether the ranges of the keys can change the order of these leaves, and are known well enough for that. If a table
// says nothing about its keys, or the types of two keys differ, the number of rows is a guess anyway. A better number
// for one part of it often made the order worse.
bool RangesDecide(const std::vector<EquivClass>& equiv_classes, const std::vector<DirectEq>& direct_eqs, uint32_t leaves) {
  if (!direct_eqs.empty()) return false;
  bool differ = false;
  for (const auto& ec : equiv_classes) {
    if (!(ec.leaf_mask & leaves)) continue;
    for (const auto& m : ec.members) {
      if (!m.range) return false;
      // Less than half of a table's keys are in the range of another one.
      for (const auto& other : ec.members) differ |= SideKey{m.ndv, m.range}.Narrow(other.range) < 0.5;
    }
  }
  return differ;
}

// Preserves original FROM-clause connected left-deep join order when a multi-leaf
// predicate can throw, so runtime error evaluation order stays unchanged. Only the
// side that a join keeps in memory can be either one, see KeepLeft.
Relation ExecuteFromOrderInnerJoins(PlannerState& st,
                                    std::vector<Relation> leaves,
                                    std::vector<MultiLeafPred> multi,
                                    std::vector<ExprAst>& leftover_preds) {
  std::vector<ColumnRef> source_order;
  for (const auto& leaf : leaves) {
    source_order.insert(source_order.end(), leaf.columns.begin(), leaf.columns.end());
  }
  std::set<size_t> joined_set{0};
  Relation current = std::move(leaves[0]);
  std::vector<bool> used(leaves.size(), false);
  used[0] = true;

  auto is_eq_between = [&](const MultiLeafPred& pi, const std::set<size_t>& lhs_set, size_t rhs_idx,
                           ExprAst& out_l, ExprAst& out_r) -> bool {
    if (pi.ast.kind != ExprKind::Binary || pi.ast.text != "=" || pi.ast.args.size() != 2) return false;
    if (pi.lhs_deps.empty() || pi.rhs_deps.empty()) return false;
    if (IsSubsetSet(pi.lhs_deps, lhs_set) && pi.rhs_deps.size() == 1 && *pi.rhs_deps.begin() == rhs_idx) {
      out_l = pi.ast.args[0];
      out_r = pi.ast.args[1];
      return true;
    }
    if (IsSubsetSet(pi.rhs_deps, lhs_set) && pi.lhs_deps.size() == 1 && *pi.lhs_deps.begin() == rhs_idx) {
      out_l = pi.ast.args[1];
      out_r = pi.ast.args[0];
      return true;
    }
    return false;
  };

  for (size_t step = 1; step < leaves.size(); ++step) {
    size_t best_leaf = leaves.size();
    size_t best_edges = 0;
    for (size_t cand = 0; cand < leaves.size(); ++cand) {
      if (used[cand]) continue;
      size_t edges = 0;
      for (const auto& pi : multi) {
        if (pi.consumed) continue;
        ExprAst l, r;
        if (is_eq_between(pi, joined_set, cand, l, r)) ++edges;
      }
      if (best_leaf == leaves.size() || edges > best_edges) {
        best_leaf = cand;
        best_edges = edges;
      }
    }
    std::vector<std::pair<ExprAst, ExprAst>> eqs;
    std::vector<ExprAst> join_residuals;
    std::set<size_t> next_set = joined_set;
    next_set.insert(best_leaf);
    auto& leaf = leaves[best_leaf];
    for (auto& pi : multi) {
      if (pi.consumed) continue;
      ExprAst l, r;
      if (is_eq_between(pi, joined_set, best_leaf, l, r)) {
        eqs.emplace_back(std::move(l), std::move(r));
        pi.consumed = true;
        continue;
      }
      if (pi.synthetic_key_only) continue;
      if (IsSubsetSet(pi.deps, next_set)) {
        join_residuals.push_back(pi.ast);
        pi.consumed = true;
      }
    }
    const auto& columns = current.columns;
    const auto key_may_overflow = [&](const auto& eq) { return MayOverflow(columns, BindExpr(st, eq.first, columns).expr); };
    if (KeepLeft(st, current.query, leaf.query, JoinType::Inner) && !MayOverflow(current.query) && std::ranges::none_of(eqs, key_may_overflow)) {
      for (auto& [l, r] : eqs) std::swap(l, r);
      std::swap(current, leaf);
    }
    current = ExecuteInnerJoinPair(st, std::move(current), std::move(leaf), eqs, join_residuals);
    joined_set = std::move(next_set);
    used[best_leaf] = true;
  }
  for (const auto& pi : multi) {
    if (!pi.consumed && !pi.synthetic_key_only) leftover_preds.push_back(pi.ast);
  }
  current.columns = std::move(source_order);
  return current;
}

}  // namespace

std::vector<OrLeafFilters> ExtractOrLeafFilters(PlannerState& st,
                                                const ExprAst& or_pred,
                                                const std::vector<Relation>& leaves) {
  std::vector<OrLeafFilters> out(leaves.size());
  if (st.inferred_params) return out;
  std::vector<const ExprAst*> arms;
  SplitDisjuncts(or_pred, arms);
  if (arms.size() < 2) return out;

  // Split each arm into top-level AND conjuncts once.
  std::vector<std::vector<const ExprAst*>> arm_conjs(arms.size());
  for (size_t a = 0; a < arms.size(); ++a) {
    SplitConjuncts(*arms[a], arm_conjs[a]);
  }

  for (size_t leaf = 0; leaf < leaves.size(); ++leaf) {
    // Collect non-throwing single-leaf conjuncts for `leaf` in every arm (verified after
    // binding so constant-folded expressions such as `1 + 10` or `CAST('1994-01-01' AS DATE)`
    // are recognized as safe literals).
    std::vector<std::vector<const ExprAst*>> per_arm(arms.size());
    bool every_arm_constrained = true;
    for (size_t a = 0; a < arms.size(); ++a) {
      for (const ExprAst* c : arm_conjs[a]) {
        std::set<size_t> deps;
        CollectLeafDeps(*c, leaves, deps);
        if (deps.size() != 1 || *deps.begin() != leaf) continue;
        auto cb = CoerceTo(st, BindExpr(st, *c, leaves[leaf].columns, nullptr, nullptr, Type::Boolean),
                           Type::Boolean, c->pos);
        // The join tests the whole OR again. A text for each row of the table can cost more than that.
        if (!IsNonThrowingBound(leaves[leaf].columns, cb.expr) || ComputesText(leaves[leaf].columns, cb.expr)) continue;
        per_arm[a].push_back(c);
      }
      if (per_arm[a].empty()) {
        every_arm_constrained = false;
        break;
      }
    }
    if (!every_arm_constrained) continue;

    // 1. Factor out conjuncts structurally present in ALL arms as separate top-level filters.
    std::vector<const ExprAst*> common;
    for (const ExprAst* cand : per_arm[0]) {
      bool already = false;
      for (const ExprAst* existing : common) {
        if (AstStructurallyEqual(*existing, *cand)) { already = true; break; }
      }
      if (already) continue;
      bool in_all = true;
      for (size_t a = 1; a < arms.size(); ++a) {
        bool found = false;
        for (const ExprAst* other : per_arm[a]) {
          if (AstStructurallyEqual(*cand, *other)) { found = true; break; }
        }
        if (!found) { in_all = false; break; }
      }
      if (in_all) {
        common.push_back(cand);
        out[leaf].filters.push_back(*cand);
      }
    }

    // 2. Build disjunction over remaining non-common conjuncts when every arm still has one.
    std::vector<ExprAst> remaining_arms;
    bool all_have_remaining = true;
    for (size_t a = 0; a < arms.size(); ++a) {
      std::vector<const ExprAst*> rem;
      for (const ExprAst* c : per_arm[a]) {
        bool is_common = false;
        for (const ExprAst* cm : common) {
          if (AstStructurallyEqual(*c, *cm)) { is_common = true; break; }
        }
        if (!is_common) rem.push_back(c);
      }
      if (rem.empty()) {
        all_have_remaining = false;
        break;
      }
      std::vector<ExprAst> terms;
      for (const ExprAst* term : rem) terms.push_back(*term);
      ExprAst arm_expr = CombineTerms("and", std::move(terms));
      bool dup = false;
      for (const auto& prev : remaining_arms) {
        if (AstStructurallyEqual(prev, arm_expr)) { dup = true; break; }
      }
      if (!dup) remaining_arms.push_back(std::move(arm_expr));
    }
    if (all_have_remaining && !remaining_arms.empty()) {
      out[leaf].filters.push_back(CombineTerms("or", std::move(remaining_arms)));
    }
  }

  return out;
}

void JoinByKeysWithNulls(std::vector<MultiLeafPred>& conditions, const std::vector<Relation>& leaves) {
  const auto compares = [](const MultiLeafPred& c, std::string_view op) { return c.ast.kind == ExprKind::Binary && c.ast.text == op; };
  if (std::ranges::none_of(conditions, [&](const auto& c) { return compares(c, "is_not_distinct_from"); })) return;
  // The inputs that equalities connect have the same number. One that reads several inputs on a side gives no key between those.
  std::vector<size_t> group(leaves.size());
  std::iota(group.begin(), group.end(), size_t{0});
  for (const auto& c : conditions)
    if (compares(c, "=") && c.lhs_deps.size() == 1 && c.rhs_deps.size() == 1)
      std::ranges::replace(group, size_t{group[*c.rhs_deps.begin()]}, size_t{group[*c.lhs_deps.begin()]});
  const auto column = [&](const ExprAst& ast) {
    const auto at = ResolveUniqueLeafColumn(ast, leaves);
    return at ? &leaves[at->leaf].columns[at->col_idx] : nullptr;
  };
  std::vector<MultiLeafPred> out;
  for (auto& c : conditions) {
    std::vector<std::pair<ExprAst, ExprAst>> keys;
    if (compares(c, "is_not_distinct_from") && c.deps.size() == 2 && group[*c.deps.begin()] != group[*c.deps.rbegin()])
      keys = KeysWithNulls(c.ast.args[0], column(c.ast.args[0]), c.ast.args[1], column(c.ast.args[1]));
    for (auto& [a, b] : keys) {
      MultiLeafPred key{Node(ExprKind::Binary, c.ast.pos, "="), c.deps, false, false, {}, {}};
      CollectLeafDeps(a, leaves, key.lhs_deps);
      CollectLeafDeps(b, leaves, key.rhs_deps);
      key.ast.args = {std::move(a), std::move(b)};
      SetNesting(key.ast);
      out.push_back(std::move(key));
    }
    if (keys.empty()) out.push_back(std::move(c));
  }
  conditions = std::move(out);
}

Relation OrderAndExecuteInnerJoins(PlannerState& st,
                                   std::vector<Relation> leaves,
                                   std::vector<MultiLeafPred> multi,
                                   std::vector<ExprAst>& leftover_preds,
                                   bool preserve_from_order) {
  if (preserve_from_order) {
    return ExecuteFromOrderInnerJoins(st, std::move(leaves), std::move(multi), leftover_preds);
  }
  const size_t n = leaves.size();

  // Preserve SQL FROM-clause column order for the final output schema.
  std::vector<ColumnRef> source_order;
  for (const auto& leaf : leaves) {
    source_order.insert(source_order.end(), leaf.columns.begin(), leaf.columns.end());
  }

  // 1. Build equality equivalence classes over same-type unique column equalities.
  //    Never merge two distinct columns of a leaf whose top stage contains potentially
  //    throwing computations, because pushing c0 = cj onto that leaf would run ahead of
  //    its computed values/predicates and could hide runtime errors.
  std::vector<bool> leaf_filter_safe(n, false);
  for (size_t i = 0; i < n; ++i) {
    leaf_filter_safe[i] = CanSafelyPushFilterOntoLeaf(leaves[i].query);
  }
  struct DsuNode {
    size_t leaf;
    size_t col_idx;
    size_t parent;
    Position pos;
    std::set<size_t> unsafe_leaves;
  };
  std::vector<DsuNode> dsu;
  std::unordered_map<std::string, size_t> phys_to_dsu;
  auto get_dsu = [&](size_t leaf, size_t col_idx, Position pos) -> size_t {
    const std::string& phys = leaves[leaf].columns[col_idx].physical;
    auto it = phys_to_dsu.find(phys);
    if (it != phys_to_dsu.end()) return it->second;
    const size_t id = dsu.size();
    DsuNode node{leaf, col_idx, id, pos, {}};
    if (!leaf_filter_safe[leaf]) node.unsafe_leaves.insert(leaf);
    dsu.push_back(std::move(node));
    phys_to_dsu.emplace(phys, id);
    return id;
  };
  auto find_root = [&](size_t x) {
    while (dsu[x].parent != x) {
      dsu[x].parent = dsu[dsu[x].parent].parent;
      x = dsu[x].parent;
    }
    return x;
  };

  std::vector<bool> in_equiv_class(multi.size(), false);
  for (size_t i = 0; i < multi.size(); ++i) {
    const auto& pi = multi[i];
    if (pi.synthetic_key_only || pi.consumed) continue;
    if (pi.ast.kind != ExprKind::Binary || pi.ast.text != "=" || pi.ast.args.size() != 2) continue;
    auto c0 = ResolveUniqueLeafColumn(pi.ast.args[0], leaves);
    auto c1 = ResolveUniqueLeafColumn(pi.ast.args[1], leaves);
    if (!c0 || !c1 || c0->leaf == c1->leaf) continue;
    const auto& ref0 = leaves[c0->leaf].columns[c0->col_idx];
    const auto& ref1 = leaves[c1->leaf].columns[c1->col_idx];
    // Strict same-type check ensures transitivity; skip untyped NULL placeholders during inference.
    if (ref0.type != ref1.type || ref0.untyped_null || ref1.untyped_null) continue;
    const size_t r0 = find_root(get_dsu(c0->leaf, c0->col_idx, pi.ast.pos));
    const size_t r1 = find_root(get_dsu(c1->leaf, c1->col_idx, pi.ast.pos));
    if (r0 != r1) {
      if (HasOverlapSet(dsu[r0].unsafe_leaves, dsu[r1].unsafe_leaves)) continue;
      dsu[r1].parent = r0;
      dsu[r0].unsafe_leaves.insert(dsu[r1].unsafe_leaves.begin(), dsu[r1].unsafe_leaves.end());
    }
    in_equiv_class[i] = true;
  }

  std::unordered_map<size_t, std::vector<size_t>> root_groups;
  for (size_t id = 0; id < dsu.size(); ++id) {
    root_groups[find_root(id)].push_back(id);
  }

  std::vector<EquivClass> equiv_classes;
  for (auto& [root, ids] : root_groups) {
    // Group members by leaf. If one leaf has multiple columns in the same equivalence
    // class (e.g. a.x = b.k AND b.k = a.y), push c0 = cj onto that leaf directly so
    // every leaf has at most one canonical representative per equivalence class.
    std::unordered_map<size_t, std::vector<size_t>> by_leaf;
    for (size_t id : ids) by_leaf[dsu[id].leaf].push_back(id);
    if (by_leaf.size() < 2) continue;

    EquivClass ec;
    ec.pos = dsu[ids[0]].pos;
    for (auto& [leaf_idx, leaf_ids] : by_leaf) {
      std::sort(leaf_ids.begin(), leaf_ids.end());
      const size_t rep_col = dsu[leaf_ids[0]].col_idx;
      const std::string& rep_phys = leaves[leaf_idx].columns[rep_col].physical;
      for (size_t k = 1; k < leaf_ids.size(); ++k) {
        const size_t other_col = dsu[leaf_ids[k]].col_idx;
        const std::string& other_phys = leaves[leaf_idx].columns[other_col].physical;
        leaves[leaf_idx].query = leaves[leaf_idx].query.Filter(Col(rep_phys).Equal(Col(other_phys)));
      }
      ec.members.push_back({leaf_idx, rep_col, std::nullopt});
      if (n <= 32) ec.leaf_mask |= (uint32_t{1} << leaf_idx);
    }
    std::sort(ec.members.begin(), ec.members.end(),
              [](const EquivMember& a, const EquivMember& b) { return a.leaf < b.leaf; });
    equiv_classes.push_back(std::move(ec));
  }

  // 2. Estimate per-leaf cardinality from metadata, and the NDVs of columns in equalities.
  std::vector<std::vector<std::string>> compared(n);
  for (const auto& p : multi) {
    if (p.ast.kind != ExprKind::Binary || p.ast.text != "=" || p.ast.args.size() != 2) continue;
    for (const auto& side : p.ast.args)
      if (const auto c = ResolveUniqueLeafColumn(side, leaves))
        compared[c->leaf].push_back(leaves[c->leaf].columns[c->col_idx].physical);
  }
  std::vector<QueryStats> leaf_stats(n);
  double rows_of_all = 0.0;
  for (size_t i = 0; i < n; ++i) {
    leaf_stats[i] = EstimateQueryStats(leaves[i].query, compared[i]);
    rows_of_all += leaf_stats[i].base_rows;
  }
  // For two tables without a condition, their sizes tell enough.
  const auto filtered = [](const QueryStats& leaf) { return leaf.rows < leaf.base_rows; };
  double largest = 0.0, second = 0.0;
  bool in_memory = false;
  for (const auto& leaf : leaf_stats) {
    in_memory |= !leaf.has_parquet_probe;
    second = std::max(second, std::min(largest, leaf.base_rows));
    largest = std::max(largest, leaf.base_rows);
  }
  const bool many_rows = rows_of_all >= static_cast<double>(RowsWorthALook().load(std::memory_order_relaxed));
  if (n > 2 ? many_rows || (in_memory && largest * second >= kPairsWorthALook) : many_rows && std::ranges::any_of(leaf_stats, filtered)) {
    for (size_t i = 0; i < n; ++i) leaf_stats[i] = EstimateQueryStats(leaves[i].query, compared[i], true);
  }
  // To look into a file takes longer. If only one table is large, the join keeps the others anyway.
  const auto large = [least = static_cast<double>(RowsWorthAFileLook().load(std::memory_order_relaxed))](const QueryStats& leaf) { return leaf.rows_to_read >= least; };
  if (std::ranges::count_if(leaf_stats, large) >= 2)
    for (size_t i = 0; i < n; ++i) {
      if (!leaf_stats[i].has_parquet_probe || !filtered(leaf_stats[i]) || !large(leaf_stats[i])) continue;
      leaf_stats[i] = EstimateQueryStats(leaves[i].query, compared[i], true, &st.statement.file_looks);
      if (leaf_stats[i].seen.first) leaves[i].query = detail::QueryAccess::WithSeen(leaves[i].query, leaf_stats[i].seen);
    }
  // The bounds of a key say how many values it has at most. If its numbers have gaps, that can be a thousand times too many. Then hardly a
  // row seems to have a partner in any other table, and the join that drops nothing looks like the best one to begin with.
  if (n > 2 && many_rows) {
    constexpr double kFarTooMany = 8;
    std::set<std::pair<size_t, size_t>> looked;  // Of a key without repeats, another look for its next partner would say the same.
    const auto check = [&](size_t leaf, size_t col_idx, size_t other) {
      auto& stats = leaf_stats[leaf];
      const auto field = LeafField(leaves[leaf], col_idx);
      if (field >= stats.col_ndv.size()) return;
      stats.col_most.resize(stats.col_ndv.size());
      auto &values = stats.col_ndv[field], &most = stats.col_most[field];
      if (std::min(values.value_or(stats.base_rows), most.value_or(stats.base_rows)) < kFarTooMany * std::max(1.0, leaf_stats[other].base_rows) || !looked.emplace(leaf, field).second) return;
      if (const auto count = CountValues(leaves[leaf].query, leaves[leaf].columns[col_idx].physical, st.statement.file_looks)) {
        values = std::min(*count, values.value_or(*count));
        most = std::min(*count, most.value_or(*count));
      }
    };
    for (const auto& ec : equiv_classes)
      for (const auto& a : ec.members)
        for (const auto& b : ec.members) if (a.leaf != b.leaf) check(a.leaf, a.col_idx, b.leaf);
    for (size_t i = 0; i < multi.size(); ++i) {
      const auto& ast = multi[i].ast;
      if (in_equiv_class[i] || ast.kind != ExprKind::Binary || ast.text != "=" || ast.args.size() != 2) continue;
      const auto a = ResolveUniqueLeafColumn(ast.args[0], leaves), b = ResolveUniqueLeafColumn(ast.args[1], leaves);
      if (!a || !b || a->leaf == b->leaf) continue;
      check(a->leaf, a->col_idx, b->leaf);
      check(b->leaf, b->col_idx, a->leaf);
    }
  }
  // The number of values of a column, if somebody has counted them. Otherwise it is a guess, as for the key of a grouping.
  const auto counted = [&](size_t leaf, size_t col_idx) {
    auto values = LookupLeafColMost(leaves[leaf], leaf_stats[leaf], col_idx);
    if (values) *values = std::min(*values, LookupLeafColNdv(leaves[leaf], leaf_stats[leaf], col_idx).value_or(*values));
    return values;
  };

  for (auto& ec : equiv_classes) {
    double ec_min_domain = std::numeric_limits<double>::infinity();
    for (auto& m : ec.members) {
      m.ndv = LookupLeafColNdv(leaves[m.leaf], leaf_stats[m.leaf], m.col_idx);
      m.range = LookupLeafColRange(leaves[m.leaf], leaf_stats[m.leaf], m.col_idx);
      const auto field = LeafField(leaves[m.leaf], m.col_idx);
      m.repeats = field < leaf_stats[m.leaf].col_run.size() && leaf_stats[m.leaf].col_run[field].value_or(1.0) > 1.1;
    }
    for (const auto& m : ec.members) {
      const double dom = m.ndv.value_or(std::max(1.0, leaf_stats[m.leaf].base_rows));
      ec_min_domain = std::min(ec_min_domain, dom);
    }
    // For columns without metadata bounds (e.g. in-memory tables), the smallest
    // table in the equivalence class bounds the join-key domain (catching FK-FK
    // many-to-many joins like customer.nk = supplier.nk via nation.nk).
    if (std::isfinite(ec_min_domain)) {
      for (auto& m : ec.members) {
        if (!m.ndv) m.ndv = std::max(1.0, ec_min_domain);
      }
    }
    // As in NdvOfKeys. And a column of which nobody knows anything has no more values than one that it is compared with.
    std::optional<double> fewest;
    for (auto& m : ec.members)
      if (const auto values = counted(m.leaf, m.col_idx)) {
        m.ndv = std::min(*values, m.ndv.value_or(*values));
        fewest = std::min(*values, fewest.value_or(*values));
      }
    for (auto& m : ec.members)
      if (fewest && !counted(m.leaf, m.col_idx)) m.ndv = fewest;
    ec.counted = fewest.has_value();
  }

  // 3. Classify remaining predicates into direct equalities vs residuals.
  std::vector<DirectEq> direct_eqs;
  std::vector<ResidualInfo> residuals;
  for (size_t i = 0; i < multi.size(); ++i) {
    if (in_equiv_class[i] || multi[i].consumed) continue;
    auto& pi = multi[i];
    bool is_direct_eq = false;
    if (pi.ast.kind == ExprKind::Binary && pi.ast.text == "=" && pi.ast.args.size() == 2 &&
        !pi.lhs_deps.empty() && !pi.rhs_deps.empty() && !HasOverlapSet(pi.lhs_deps, pi.rhs_deps)) {
      is_direct_eq = true;
    }
    if (is_direct_eq) {
      auto c0 = ResolveUniqueLeafColumn(pi.ast.args[0], leaves);
      auto c1 = ResolveUniqueLeafColumn(pi.ast.args[1], leaves);
      // Skip synthetic OR-extracted equalities already represented by an equivalence class
      // so the join does not hash duplicate key columns.
      if (pi.synthetic_key_only && c0 && c1) {
        const auto it0 = phys_to_dsu.find(leaves[c0->leaf].columns[c0->col_idx].physical);
        const auto it1 = phys_to_dsu.find(leaves[c1->leaf].columns[c1->col_idx].physical);
        if (it0 != phys_to_dsu.end() && it1 != phys_to_dsu.end() &&
            find_root(it0->second) == find_root(it1->second)) {
          pi.consumed = true;
          continue;
        }
      }
      DirectEq de;
      de.pred_idx = i;
      if (n <= 32) {
        for (size_t d : pi.lhs_deps) de.lhs_mask |= (uint32_t{1} << d);
        for (size_t d : pi.rhs_deps) de.rhs_mask |= (uint32_t{1} << d);
      }
      de.lhs = c0;
      de.rhs = c1;
      if (c0) de.lhs_ndv = LookupLeafColNdv(leaves[c0->leaf], leaf_stats[c0->leaf], c0->col_idx);
      if (c1) de.rhs_ndv = LookupLeafColNdv(leaves[c1->leaf], leaf_stats[c1->leaf], c1->col_idx);
      if (c0 && c1)
        std::tie(de.lhs_ndv, de.rhs_ndv) = NdvOfKeys(leaf_stats[c0->leaf], LeafField(leaves[c0->leaf], c0->col_idx),
                                                     leaf_stats[c1->leaf], LeafField(leaves[c1->leaf], c1->col_idx));
      const auto values0 = c0 ? counted(c0->leaf, c0->col_idx) : std::nullopt, values1 = c1 ? counted(c1->leaf, c1->col_idx) : std::nullopt;
      if (values0.has_value() != values1.has_value()) de.lhs_ndv = de.rhs_ndv = values0 ? values0 : values1;
      de.counted = values0 || values1;
      direct_eqs.push_back(de);
    } else if (!pi.synthetic_key_only) {
      ResidualInfo ri;
      ri.pred_idx = i;
      if (n <= 32) {
        for (size_t d : pi.deps) ri.deps_mask |= (uint32_t{1} << d);
      }
      residuals.push_back(ri);
    }
  }

  // Of an equality of which nobody knows anything, a tenth of all pairs is left, as of a comparison with a constant. If each value counted
  // as unique, the join that makes billions of pairs would look like the smallest one.
  if (std::ranges::any_of(equiv_classes, &EquivClass::counted) || std::ranges::any_of(direct_eqs, &DirectEq::counted)) {
    for (auto& ec : equiv_classes)
      if (!ec.counted) for (auto& m : ec.members) m.ndv = kUnknownValues;
    for (auto& de : direct_eqs)
      if (!de.counted) de.lhs_ndv = de.rhs_ndv = kUnknownValues;
  }

  // For each set of columns that is unique in a leaf: the leaves that each of its columns is compared with.
  std::vector<std::vector<std::vector<uint32_t>>> lookups(n <= 32 ? n : 0);
  for (size_t leaf = 0; leaf < lookups.size(); ++leaf) {
    if (leaf_stats[leaf].unique.empty()) continue;
    std::vector<uint32_t> partners(detail::QueryAccess::OutputSchema(leaves[leaf].query).fields.size());
    const auto compare = [&](size_t col_idx, size_t other, Type other_type) {
      const auto field = LeafField(leaves[leaf], col_idx);
      if (field < partners.size() && StayDistinct(leaves[leaf].columns[col_idx].type, other_type)) partners[field] |= uint32_t{1} << other;
    };
    for (const auto& ec : equiv_classes) {
      const auto own = std::ranges::find(ec.members, leaf, &EquivMember::leaf);
      if (own == ec.members.end()) continue;
      for (const auto& m : ec.members)
        if (m.leaf != leaf) compare(own->col_idx, m.leaf, leaves[m.leaf].columns[m.col_idx].type);
    }
    for (const auto& de : direct_eqs) {
      const auto& sides = multi[de.pred_idx].ast.args;
      const auto compare_with = [&](const std::optional<ResolvedLeafCol>& own, uint32_t others, const ExprAst& value) {
        if (!own || own->leaf != leaf || !std::has_single_bit(others)) return;
        const size_t other = std::countr_zero(others);
        compare(own->col_idx, other, BindExpr(st, value, leaves[other].columns).type);
      };
      compare_with(de.lhs, de.rhs_mask, sides[1]);
      compare_with(de.rhs, de.lhs_mask, sides[0]);
    }
    for (const auto& columns : leaf_stats[leaf].unique) {
      auto& compared = lookups[leaf].emplace_back();
      for (const size_t c : columns) compared.push_back(partners.at(c));
    }
  }
  // Whether a row of `others` meets at most one of `side`, because the join compares all columns of such a set.
  auto meets_one = [&](uint32_t side, uint32_t others) {
    return std::has_single_bit(side) && std::ranges::any_of(lookups[std::countr_zero(side)], [&](const auto& compared) {
      return std::ranges::all_of(compared, [&](uint32_t with) { return with & others; });
    });
  };

  // 4. Plan join tree: DPccp for N <= 12, cost-based greedy for N > 12.
  std::vector<JoinTreeNode> tree_nodes;
  int root_node = -1;

  auto add_leaf_node = [&](size_t leaf_idx) -> int {
    int id = static_cast<int>(tree_nodes.size());
    JoinTreeNode node;
    node.is_leaf = true;
    node.leaf_idx = leaf_idx;
    node.rows = leaf_stats[leaf_idx].rows;
    node.base_rows = leaf_stats[leaf_idx].base_rows;
    node.cost = 0.0;
    node.has_parquet_probe = leaf_stats[leaf_idx].has_parquet_probe;
    // A streaming limit can disable shared materialization. Only reuse
    // non-throwing filters and projections on repeatable inputs.
    const auto& data = detail::QueryAccess::Data(leaves[leaf_idx].query);
    const auto& plan = data.StageShape();
    node.repeatable = leaf_filter_safe[leaf_idx] && (data.input->table || data.input->scan) &&
                      !plan.upstream && !plan.aggregate && !plan.ExtendsRows() && !plan.row_limit &&
                      !plan.single_row && plan.order.empty();
    node.leaf_set.insert(leaf_idx);
    tree_nodes.push_back(std::move(node));
    return id;
  };

  if (n <= kMaxDpccpLeaves) {
    // Build undirected graph adjacency from equivalence classes and 2-leaf direct equalities.
    std::vector<uint32_t> adj(n, 0);
    for (const auto& ec : equiv_classes) {
      for (const auto& m : ec.members) {
        adj[m.leaf] |= (ec.leaf_mask & ~(uint32_t{1} << m.leaf));
      }
    }
    for (const auto& de : direct_eqs) {
      if (std::popcount(de.lhs_mask) == 1 && std::popcount(de.rhs_mask) == 1) {
        const size_t u = static_cast<size_t>(std::countr_zero(de.lhs_mask));
        const size_t v = static_cast<size_t>(std::countr_zero(de.rhs_mask));
        adj[u] |= (uint32_t{1} << v);
        adj[v] |= (uint32_t{1} << u);
      }
    }

    // Decompose into connected components.
    std::vector<bool> visited(n, false);
    struct CompRoot {
      int node_id;
      uint32_t global_mask;
    };
    std::vector<CompRoot> comp_roots;

    for (size_t start = 0; start < n; ++start) {
      if (visited[start]) continue;
      std::vector<size_t> comp;
      std::vector<size_t> stack{start};
      visited[start] = true;
      while (!stack.empty()) {
        size_t u = stack.back();
        stack.pop_back();
        comp.push_back(u);
        uint32_t nb = adj[u];
        while (nb) {
          size_t v = static_cast<size_t>(std::countr_zero(nb));
          nb &= (nb - 1);
          if (!visited[v]) {
            visited[v] = true;
            stack.push_back(v);
          }
        }
      }
      std::sort(comp.begin(), comp.end());
      const size_t k = comp.size();
      if (k == 1) {
        comp_roots.push_back({add_leaf_node(comp[0]), uint32_t{1} << comp[0]});
        continue;
      }

      // Map global indices <-> local component bits [0..k-1].
      std::vector<uint32_t> local_adj(k, 0);
      std::vector<int> global_to_local(n, -1);
      for (size_t li = 0; li < k; ++li) global_to_local[comp[li]] = static_cast<int>(li);
      for (size_t li = 0; li < k; ++li) {
        uint32_t nb = adj[comp[li]];
        while (nb) {
          size_t g = static_cast<size_t>(std::countr_zero(nb));
          nb &= (nb - 1);
          if (global_to_local[g] >= 0) local_adj[li] |= (uint32_t{1} << global_to_local[g]);
        }
      }

      const uint32_t num_masks = uint32_t{1} << k;
      std::vector<uint32_t> local_to_global(num_masks, 0);
      for (uint32_t m = 1; m < num_masks; ++m) {
        uint32_t lsb = m & (~m + 1u);
        size_t bit = static_cast<size_t>(std::countr_zero(lsb));
        local_to_global[m] = local_to_global[m ^ lsb] | (uint32_t{1} << comp[bit]);
      }

      struct DpEntry {
        bool valid = false;
        uint32_t left_local = 0;
        uint32_t right_local = 0;
        double rows = 0.0;
        double base_rows = 0.0;
        double filtered = 1.0;  // The part of the rows that filters have left, as far as that is known.
        double cost = std::numeric_limits<double>::infinity();
        double keep_first = kBuildCost, keep_second = kBuildCost;  // Of a join: what a row of either side costs if it is kept.
        // Whether each row of a join is known to meet at most one on the other side: in all joins of these leaves,
        // and in all but the last one of the chosen order.
        bool bounded = false, inputs_bounded = false;
        bool has_parquet_probe = false;
      };
      std::vector<DpEntry> dp;
      const auto add_leaves = [&] {
        dp.assign(num_masks, {});
        for (size_t li = 0; li < k; ++li) {
          auto& e = dp[uint32_t{1} << li];
          e.valid = true;
          e.rows = leaf_stats[comp[li]].rows;
          e.base_rows = leaf_stats[comp[li]].base_rows;
          // Without ranges, something else than a filter can have dropped rows.
          if (e.rows > 0.0 && e.rows < e.base_rows && !leaf_stats[comp[li]].col_range.empty()) e.filtered = e.rows / e.base_rows;
          e.cost = 0.0;
          e.bounded = true;
          e.has_parquet_probe = leaf_stats[comp[li]].has_parquet_probe;
        }
      };

      // The leaves that are tables in memory and that the planner has looked at, and those of them that have a condition.
      uint32_t looked_at = 0;
      uint32_t with_condition = 0;
      for (size_t li = 0; li < k; ++li) {
        const auto& leaf = leaf_stats[comp[li]];
        if (leaf.looked_at) looked_at |= uint32_t{1} << li;
        if (leaf.looked_at && filtered(leaf)) with_condition |= uint32_t{1} << li;
      }
      // What a row costs on the side that a join keeps.
      const auto cost_to_keep = [&](uint32_t side, const DpEntry& kept, const std::optional<Range>& keys, bool repeats, double probe_rows) {
        // The lines of orders can have as many rows as there are places between the first and the last order, and still leave most of these empty.
        if (!keys || repeats || !std::has_single_bit(side) || !(side & looked_at)) return kBuildCost;
        const double places = keys->second - keys->first + 1.0;
        // With as many rows as places, hardly any key is there twice then. The rest is what the join asks.
        const bool array = kept.base_rows >= 0.9 * places && kept.base_rows <= 1.1 * places &&
                           (places <= 2.0 * kept.rows || 4.0 * places <= std::min(probe_rows, kMaxArrayBytes));
        return array ? kArrayBuildCost : kBuildCost;
      };

      // Nine tables with one common key have 18,000 pairs to look at, so they share this list.
      std::vector<std::pair<std::optional<double>, std::optional<double>>> key_ndvs;
      // The rows of a join of two sets of leaves. The usual estimate only counts how many values a key has, which takes
      // the rows that a filter leaves for evenly spread over them. The other one takes the opposite for true: as many of
      // these rows as possible lie in the range that both sides have, where alone they can find a partner. This is so
      // for one year of a long calendar if only a few years have sales.
      bool in_shared_range = false;
      const auto join = [&](uint32_t s1, uint32_t s2, const DpEntry& P, const DpEntry& B) {
        const uint32_t g1 = local_to_global[s1];
        const uint32_t g2 = local_to_global[s2];
        DpEntry out;
        key_ndvs.clear();
        double part1 = 1.0, part2 = 1.0;
        std::optional<Range> range1, range2;
        bool repeats1 = false, repeats2 = false;
        for (const auto& ec : equiv_classes) {
          if ((ec.leaf_mask & g1) && (ec.leaf_mask & g2)) {
            SideKey key1, key2;
            for (const auto& m : ec.members) {
              const bool first = g1 & (uint32_t{1} << m.leaf);
              if (!first && !(g2 & (uint32_t{1} << m.leaf))) continue;
              auto& key = first ? key1 : key2;
              (first ? repeats1 : repeats2) |= m.repeats;
              if (!key.ndv) key = {m.ndv, m.range};
              else if (in_shared_range) key.Narrow(m.range);
            }
            range1 = key1.range;
            range2 = key2.range;
            if (in_shared_range) {
              part1 *= key1.Narrow(key2.range);
              part2 *= key2.Narrow(range1);
            }
            key_ndvs.emplace_back(key1.ndv, key2.ndv);
          }
        }
        for (const auto& de : direct_eqs) {
          if ((de.lhs_mask & g1) == de.lhs_mask && (de.rhs_mask & g2) == de.rhs_mask) {
            key_ndvs.emplace_back(de.lhs_ndv, de.rhs_ndv);
          } else if ((de.rhs_mask & g1) == de.rhs_mask && (de.lhs_mask & g2) == de.lhs_mask) {
            key_ndvs.emplace_back(de.rhs_ndv, de.lhs_ndv);
          }
        }
        if (key_ndvs.empty()) return out;
        const auto est = EstimateEquiJoinCardinality(P.rows * std::min(1.0, part1 / P.filtered), P.base_rows * part1,
                                                     B.rows * std::min(1.0, part2 / B.filtered), B.base_rows * part2, key_ndvs);
        out.valid = true;
        out.rows = est.rows;
        out.base_rows = est.base_rows;
        // Each row meets at most one on a side whose keys are unique, and none if a condition has dropped that one.
        const bool one1 = meets_one(g1, g2), one2 = meets_one(g2, g1);
        const auto at_most_one = [&](const DpEntry& all, const DpEntry& unique) {
          out.rows = std::min(out.rows, std::max(1.0, all.rows * unique.rows / std::max(1.0, unique.base_rows)));
          out.base_rows = std::min(out.base_rows, all.base_rows);
        };
        if (one1) at_most_one(B, P);
        if (one2) at_most_one(P, B);
        out.filtered = std::min(1.0, P.filtered / part1) * std::min(1.0, B.filtered / part2);
        const uint32_t gunion = g1 | g2;
        for (const auto& ri : residuals) {
          if ((ri.deps_mask & gunion) == ri.deps_mask &&
              (ri.deps_mask & g1) != 0 && (ri.deps_mask & g2) != 0) {
            if (out.rows > 0.0) out.rows = std::max(1.0, out.rows * kResidualSel);
          }
        }
        out.bounded = P.bounded && B.bounded && (one1 || one2);
        if (key_ndvs.size() == 1) {
          out.keep_first = cost_to_keep(s1, P, range1, repeats1, B.rows);
          out.keep_second = cost_to_keep(s2, B, range2, repeats2, P.rows);
        }
        return out;
      };
      auto consider = [&](uint32_t probe_l, uint32_t build_l, const DpEntry& out, double build_cost) {
        const auto& P = dp[probe_l];
        const auto& B = dp[build_l];
        const double step_cost = ComputeJoinStepCost(P.rows, P.has_parquet_probe, B.rows, out.rows, build_cost);
        const double total_cost = SafeAdd(SafeAdd(P.cost, B.cost), step_cost);
        const bool inputs_bounded = P.bounded && B.bounded;
        auto& dst = dp[probe_l | build_l];
        dst.bounded = dst.bounded || out.bounded;
        // The estimate takes each key for unique if nothing is known about it. So orders with equal costs can give
        // any number of rows on the way, unless each step is known to give no more than it reads.
        const bool tie = std::abs(total_cost - dst.cost) <= 1e-9 * total_cost;
        // A condition that all rows passed which the planner has seen can still drop others, so its table is not the last one.
        const bool condition_first = inputs_bounded == dst.inputs_bounded && (dst.right_local & with_condition) == dst.right_local &&
                                     !(build_l & with_condition) && !(build_l & ~looked_at);
        if (!dst.valid || (tie ? (inputs_bounded && !dst.inputs_bounded) || condition_first : total_cost < dst.cost)) {
          dst.valid = true;
          dst.left_local = probe_l;
          dst.right_local = build_l;
          dst.rows = out.rows;
          dst.base_rows = out.base_rows;
          dst.filtered = out.filtered;
          dst.cost = total_cost;
          dst.inputs_bounded = inputs_bounded;
          dst.has_parquet_probe = P.has_parquet_probe;
        }
      };

      auto neighborhood = [&](uint32_t S, uint32_t X) -> uint32_t {
        uint32_t nb = 0;
        uint32_t tmp = S;
        while (tmp) {
          size_t u = static_cast<size_t>(std::countr_zero(tmp));
          tmp &= (tmp - 1);
          nb |= local_adj[u];
        }
        return nb & ~(S | X);
      };

      // Both sides can be the one that the join keeps in memory. The rows are the same.
      size_t pairs = 0;
      auto emit_pair = [&](uint32_t s1, uint32_t s2) {
        ++pairs;
        if (!dp[s1].valid || !dp[s2].valid) return;
        const auto out = join(s1, s2, dp[s1], dp[s2]);
        if (!out.valid) return;
        consider(s1, s2, out, out.keep_second);
        consider(s2, s1, out, out.keep_first);
      };

      // DPccp EnumerateCmpRec (Moerkotte & Neumann 2006) with Carry-Ripple ascending subset order.
      auto enumerate_cmp_rec = [&](auto&& self, uint32_t s1, uint32_t s2, uint32_t x) -> void {
        const uint32_t nb = neighborhood(s2, x);
        if (!nb) return;
        for (uint32_t sub = (0u - nb) & nb; sub != 0; sub = (sub - nb) & nb) {
          emit_pair(s1, s2 | sub);
        }
        for (uint32_t sub = (0u - nb) & nb; sub != 0; sub = (sub - nb) & nb) {
          self(self, s1, s2 | sub, x | nb);
        }
      };

      auto emit_csg = [&](uint32_t s1) {
        const uint32_t min_bit = s1 & (~s1 + 1u);
        const uint32_t x_base = (min_bit - 1u) | s1;
        const uint32_t nb = neighborhood(s1, x_base);
        if (!nb) return;
        for (int v = static_cast<int>(k) - 1; v >= 0; --v) {
          const uint32_t vbit = uint32_t{1} << v;
          if (!(nb & vbit)) continue;
          emit_pair(s1, vbit);
          const uint32_t x2 = x_base | (nb & (vbit - 1u)) | vbit;
          enumerate_cmp_rec(enumerate_cmp_rec, s1, vbit, x2);
        }
      };

      auto enumerate_csg_rec = [&](auto&& self, uint32_t s, uint32_t x) -> void {
        const uint32_t nb = neighborhood(s, x);
        if (!nb) return;
        for (uint32_t sub = (0u - nb) & nb; sub != 0; sub = (sub - nb) & nb) {
          emit_csg(s | sub);
        }
        for (uint32_t sub = (0u - nb) & nb; sub != 0; sub = (sub - nb) & nb) {
          self(self, s | sub, x | nb);
        }
      };

      const auto find_order = [&] {
        add_leaves();
        for (int i = static_cast<int>(k) - 1; i >= 0; --i) {
          const uint32_t s = uint32_t{1} << i;
          const uint32_t bi = s - 1u;
          emit_csg(s);
          enumerate_csg_rec(enumerate_csg_rec, s, bi | s);
        }
      };
      find_order();

      const uint32_t all = num_masks - 1u;
      if (pairs <= kMaxPairsTwice && RangesDecide(equiv_classes, direct_eqs, local_to_global[all])) {
        const auto usual = std::move(dp);
        in_shared_range = true;
        find_order();
        // What an order costs by the estimate in use.
        const auto cost_of = [&](auto&& self, const std::vector<DpEntry>& order, uint32_t mask) -> DpEntry {
          if (std::has_single_bit(mask)) return order[mask];
          const uint32_t left = order[mask].left_local, right = order[mask].right_local;
          const auto P = self(self, order, left), B = self(self, order, right);
          auto out = join(left, right, P, B);
          out.cost = SafeAdd(SafeAdd(P.cost, B.cost), ComputeJoinStepCost(P.rows, P.has_parquet_probe, B.rows, out.rows, out.keep_second));
          out.has_parquet_probe = P.has_parquet_probe;
          return out;
        };
        // Nothing tells which estimate is right. So this looks at how many times too much each order costs if it is the
        // other one, and leaves the usual order only for one that is clearly safer.
        const double risk_of_usual = cost_of(cost_of, usual, all).cost / dp[all].cost;
        in_shared_range = false;
        const double risk_of_other = cost_of(cost_of, dp, all).cost / usual[all].cost;
        // Nobody asks for a year without data, so the other one is right more often if the number of rows that a filter
        // leaves is no guess.
        if (looked_at != all && !(risk_of_usual > kSaferOrder * risk_of_other)) dp = usual;
      }

      // Materialize DP table entry into JoinTreeNode pool.
      auto build_dp_node = [&](auto&& self, uint32_t mask) -> int {
        if (std::popcount(mask) == 1) {
          size_t li = static_cast<size_t>(std::countr_zero(mask));
          return add_leaf_node(comp[li]);
        }
        const auto& e = dp[mask];
        const int lid = self(self, e.left_local);
        const int rid = self(self, e.right_local);
        int id = static_cast<int>(tree_nodes.size());
        JoinTreeNode node;
        node.is_leaf = false;
        node.left = lid;
        node.right = rid;
        node.rows = e.rows;
        node.base_rows = e.base_rows;
        node.cost = e.cost;
        node.has_parquet_probe = e.has_parquet_probe;
        node.leaf_set = tree_nodes[lid].leaf_set;
        node.leaf_set.insert(tree_nodes[rid].leaf_set.begin(), tree_nodes[rid].leaf_set.end());
        tree_nodes.push_back(std::move(node));
        return id;
      };

      comp_roots.push_back({build_dp_node(build_dp_node, all), local_to_global[all]});
    }

    // Combine multiple connected components:
    // 1. Merge components connected by hyperedge direct equalities first. If a hyperedge's
    //    side (e.g. `a.k = b.k` in `(a.k = b.k) = c.flag`) is split across multiple components
    //    that are disjoint from its other side, assemble that side first so the hyperedge
    //    executes as a hash equi-join rather than a multi-way cross join.
    while (comp_roots.size() > 1) {
      size_t best_i = 0, best_j = 1;
      bool found_equi = false;
      double best_cost = std::numeric_limits<double>::infinity();
      bool swap_ij = false;
      JoinCardEstimate best_est{};

      for (size_t i = 0; i < comp_roots.size(); ++i) {
        for (size_t j = i + 1; j < comp_roots.size(); ++j) {
          const uint32_t gi = comp_roots[i].global_mask;
          const uint32_t gj = comp_roots[j].global_mask;
          std::vector<std::pair<std::optional<double>, std::optional<double>>> key_ndvs;
          for (const auto& de : direct_eqs) {
            if ((de.lhs_mask & gi) == de.lhs_mask && (de.rhs_mask & gj) == de.rhs_mask) {
              key_ndvs.emplace_back(de.lhs_ndv, de.rhs_ndv);
            } else if ((de.rhs_mask & gi) == de.rhs_mask && (de.lhs_mask & gj) == de.lhs_mask) {
              key_ndvs.emplace_back(de.rhs_ndv, de.lhs_ndv);
            }
          }
          if (key_ndvs.empty()) continue;
          const auto& ni = tree_nodes[comp_roots[i].node_id];
          const auto& nj = tree_nodes[comp_roots[j].node_id];
          JoinCardEstimate est =
              EstimateEquiJoinCardinality(ni.rows, ni.base_rows, nj.rows, nj.base_rows, key_ndvs);
          const double c_ij = ComputeJoinStepCost(ni.rows, ni.has_parquet_probe, nj.rows, est.rows);
          const double c_ji = ComputeJoinStepCost(nj.rows, nj.has_parquet_probe, ni.rows, est.rows);
          const bool pick_ji = c_ji < c_ij;
          const double c = pick_ji ? c_ji : c_ij;
          if (!found_equi || c < best_cost) {
            found_equi = true;
            best_cost = c;
            best_i = i;
            best_j = j;
            swap_ij = pick_ji;
            best_est = est;
          }
        }
      }

      if (!found_equi) {
        // Look for a pair of components that both belong to one side of a split hyperedge
        // while staying completely disjoint from the hyperedge's opposite side.
        bool found_bridge = false;
        for (const auto& de : direct_eqs) {
          const std::pair<uint32_t, uint32_t> sides[2] = {
              {de.lhs_mask, de.rhs_mask},
              {de.rhs_mask, de.lhs_mask},
          };
          for (const auto& [side_mask, other_mask] : sides) {
            if (std::popcount(side_mask) < 2) continue;
            // Skip if any single component already mixes both sides of this hyperedge,
            // or if the opposite side already has an empty component (joining with it directly is cheaper).
            bool mixed = false;
            bool other_empty = false;
            std::vector<size_t> side_comps;
            for (size_t idx = 0; idx < comp_roots.size(); ++idx) {
              const uint32_t g = comp_roots[idx].global_mask;
              const bool in_side = (g & side_mask) != 0;
              const bool in_other = (g & other_mask) != 0;
              if (in_side && in_other) { mixed = true; break; }
              if (in_side) side_comps.push_back(idx);
              if (in_other && tree_nodes[comp_roots[idx].node_id].rows <= 0.0) other_empty = true;
            }
            if (mixed || other_empty || side_comps.size() < 2) continue;
            for (size_t a = 0; a < side_comps.size(); ++a) {
              for (size_t b = a + 1; b < side_comps.size(); ++b) {
                const size_t ci = side_comps[a];
                const size_t cj = side_comps[b];
                const auto& ni = tree_nodes[comp_roots[ci].node_id];
                const auto& nj = tree_nodes[comp_roots[cj].node_id];
                JoinCardEstimate est{SafeMul(ni.rows, nj.rows), SafeMul(ni.base_rows, nj.base_rows)};
                const double c_ij = ComputeJoinStepCost(ni.rows, ni.has_parquet_probe, nj.rows, est.rows);
                const double c_ji = ComputeJoinStepCost(nj.rows, nj.has_parquet_probe, ni.rows, est.rows);
                const bool pick_ji = c_ji < c_ij;
                const double c = pick_ji ? c_ji : c_ij;
                if (!found_bridge || c < best_cost) {
                  found_bridge = true;
                  best_cost = c;
                  best_i = ci;
                  best_j = cj;
                  swap_ij = pick_ji;
                  best_est = est;
                }
              }
            }
          }
        }
        if (!found_bridge) break;
      }

      const size_t probe_idx = swap_ij ? best_j : best_i;
      const size_t build_idx = swap_ij ? best_i : best_j;
      const int lid = comp_roots[probe_idx].node_id;
      const int rid = comp_roots[build_idx].node_id;
      const uint32_t gmask = comp_roots[probe_idx].global_mask | comp_roots[build_idx].global_mask;
      int nid = static_cast<int>(tree_nodes.size());
      JoinTreeNode node;
      node.is_leaf = false;
      node.left = lid;
      node.right = rid;
      node.rows = best_est.rows;
      node.base_rows = best_est.base_rows;
      node.cost = SafeAdd(SafeAdd(tree_nodes[lid].cost, tree_nodes[rid].cost), best_cost);
      node.has_parquet_probe = tree_nodes[lid].has_parquet_probe;
      node.leaf_set = tree_nodes[lid].leaf_set;
      node.leaf_set.insert(tree_nodes[rid].leaf_set.begin(), tree_nodes[rid].leaf_set.end());
      tree_nodes.push_back(std::move(node));

      const size_t hi = std::max(best_i, best_j);
      const size_t lo = std::min(best_i, best_j);
      comp_roots[lo] = {nid, gmask};
      comp_roots.erase(comp_roots.begin() + static_cast<std::ptrdiff_t>(hi));
    }

    // 2. Combine remaining disconnected components via left-deep cross joins anchored on
    //    the largest component (streaming probe), building each smaller component individually
    //    so we never materialize an intermediate Cartesian product on a build side.
    if (comp_roots.size() > 1) {
      size_t largest = 0;
      for (size_t i = 1; i < comp_roots.size(); ++i) {
        const auto& a = tree_nodes[comp_roots[i].node_id];
        const auto& b = tree_nodes[comp_roots[largest].node_id];
        if (a.rows > b.rows || (a.rows == b.rows && a.has_parquet_probe && !b.has_parquet_probe)) {
          largest = i;
        }
      }
      CompRoot probe = comp_roots[largest];
      comp_roots.erase(comp_roots.begin() + static_cast<std::ptrdiff_t>(largest));
      std::sort(comp_roots.begin(), comp_roots.end(), [&](const CompRoot& a, const CompRoot& b) {
        return tree_nodes[a.node_id].rows < tree_nodes[b.node_id].rows;
      });
      for (const auto& build : comp_roots) {
        const int lid = probe.node_id;
        const int rid = build.node_id;
        const double out_rows = SafeMul(tree_nodes[lid].rows, tree_nodes[rid].rows);
        const double out_base = SafeMul(tree_nodes[lid].base_rows, tree_nodes[rid].base_rows);
        const double step_cost = ComputeJoinStepCost(
            tree_nodes[lid].rows, tree_nodes[lid].has_parquet_probe, tree_nodes[rid].rows, out_rows);
        int nid = static_cast<int>(tree_nodes.size());
        JoinTreeNode node;
        node.is_leaf = false;
        node.left = lid;
        node.right = rid;
        node.rows = out_rows;
        node.base_rows = out_base;
        node.cost = SafeAdd(SafeAdd(tree_nodes[lid].cost, tree_nodes[rid].cost), step_cost);
        node.has_parquet_probe = tree_nodes[lid].has_parquet_probe;
        node.leaf_set = tree_nodes[lid].leaf_set;
        node.leaf_set.insert(tree_nodes[rid].leaf_set.begin(), tree_nodes[rid].leaf_set.end());
        tree_nodes.push_back(std::move(node));
        probe = {nid, probe.global_mask | build.global_mask};
      }
      comp_roots = {probe};
    }
    root_node = comp_roots[0].node_id;
  } else {
    // Greedy cost-based fallback for N > 12:
    // Start with the largest leaf on probe and greedily join the lowest-cost connected leaf.
    size_t start = 0;
    for (size_t i = 1; i < n; ++i) {
      if (leaf_stats[i].rows > leaf_stats[start].rows ||
          (leaf_stats[i].rows == leaf_stats[start].rows &&
           leaf_stats[i].has_parquet_probe && !leaf_stats[start].has_parquet_probe)) {
        start = i;
      }
    }
    int cur = add_leaf_node(start);
    std::vector<bool> used(n, false);
    used[start] = true;

    for (size_t step = 1; step < n; ++step) {
      size_t best_leaf = n;
      bool best_connected = false;
      bool best_swap = false;
      double best_cost = std::numeric_limits<double>::infinity();
      JoinCardEstimate best_est{};

      const auto& cur_node = tree_nodes[cur];
      for (size_t cand = 0; cand < n; ++cand) {
        if (used[cand]) continue;
        const std::set<size_t> cand_set{cand};
        std::vector<std::pair<std::optional<double>, std::optional<double>>> key_ndvs;
        for (const auto& ec : equiv_classes) {
          std::optional<double> nl, nr;
          bool in_cur = false, in_cand = false;
          for (const auto& m : ec.members) {
            if (cur_node.leaf_set.count(m.leaf)) { in_cur = true; if (!nl) nl = m.ndv; }
            if (m.leaf == cand) { in_cand = true; nr = m.ndv; }
          }
          if (in_cur && in_cand) key_ndvs.emplace_back(nl, nr);
        }
        for (const auto& de : direct_eqs) {
          const auto& pi = multi[de.pred_idx];
          if (IsSubsetSet(pi.lhs_deps, cur_node.leaf_set) && IsSubsetSet(pi.rhs_deps, cand_set)) {
            key_ndvs.emplace_back(de.lhs_ndv, de.rhs_ndv);
          } else if (IsSubsetSet(pi.rhs_deps, cur_node.leaf_set) && IsSubsetSet(pi.lhs_deps, cand_set)) {
            key_ndvs.emplace_back(de.rhs_ndv, de.lhs_ndv);
          }
        }
        const bool connected = !key_ndvs.empty();
        if (best_leaf != n && best_connected && !connected) continue;
        JoinCardEstimate est = connected
            ? EstimateEquiJoinCardinality(cur_node.rows, cur_node.base_rows,
                                          leaf_stats[cand].rows, leaf_stats[cand].base_rows, key_ndvs)
            : JoinCardEstimate{SafeMul(cur_node.rows, leaf_stats[cand].rows),
                               SafeMul(cur_node.base_rows, leaf_stats[cand].base_rows)};
        const double c_cb = ComputeJoinStepCost(cur_node.rows, cur_node.has_parquet_probe,
                                                leaf_stats[cand].rows, est.rows);
        const double c_bc = ComputeJoinStepCost(leaf_stats[cand].rows, leaf_stats[cand].has_parquet_probe,
                                                cur_node.rows, est.rows);
        const bool swap = c_bc < c_cb;
        const double cost = swap ? c_bc : c_cb;
        if (best_leaf == n || (!best_connected && connected) || cost < best_cost) {
          best_connected = connected;
          best_cost = cost;
          best_leaf = cand;
          best_swap = swap;
          best_est = est;
        }
      }
      const int cid = add_leaf_node(best_leaf);
      const int lid = best_swap ? cid : cur;
      const int rid = best_swap ? cur : cid;
      int nid = static_cast<int>(tree_nodes.size());
      JoinTreeNode node;
      node.is_leaf = false;
      node.left = lid;
      node.right = rid;
      node.rows = best_est.rows;
      node.base_rows = best_est.base_rows;
      node.cost = SafeAdd(SafeAdd(tree_nodes[lid].cost, tree_nodes[rid].cost), best_cost);
      node.has_parquet_probe = tree_nodes[lid].has_parquet_probe;
      node.leaf_set = tree_nodes[lid].leaf_set;
      node.leaf_set.insert(tree_nodes[rid].leaf_set.begin(), tree_nodes[rid].leaf_set.end());
      tree_nodes.push_back(std::move(node));
      cur = nid;
      used[best_leaf] = true;
    }
    root_node = cur;
  }

  // 5. Materialize the chosen join tree using ExecuteInnerJoinPair.
  // Keep copies of canonical ColumnRefs before `leaves` move into the join tree.
  std::vector<std::vector<ColumnRef>> saved_leaf_cols(n);
  for (size_t i = 0; i < n; ++i) saved_leaf_cols[i] = leaves[i].columns;

  auto materialize = [&](auto&& self, int node_id) -> Relation {
    detail::CheckStack();
    auto& node = tree_nodes[node_id];
    if (node.is_leaf) return std::move(leaves[node.leaf_idx]);

    Relation left_rel = self(self, node.left);
    Relation right_rel = self(self, node.right);
    const auto& s1 = tree_nodes[node.left].leaf_set;
    const auto& s2 = tree_nodes[node.right].leaf_set;
    const auto& sunion = node.leaf_set;

    std::vector<std::pair<ExprAst, ExprAst>> eqs;
    auto push_unique_eq = [&](ExprAst la, ExprAst ra) {
      for (const auto& [el, er] : eqs) {
        // ON and WHERE can hold the same condition, one by physical name and the other as written.
        if (AstStructurallyEqual(el, la, &left_rel.columns) && AstStructurallyEqual(er, ra, &right_rel.columns)) return;
      }
      eqs.emplace_back(std::move(la), std::move(ra));
    };

    // Emit one join key per equivalence class spanning both sides.
    const auto& build = tree_nodes[node.right];
    const LookupFilter* reduction = nullptr;
    std::string build_key;
    for (auto& ec : equiv_classes) {
      const EquivMember* m1 = nullptr;
      const EquivMember* m2 = nullptr;
      for (const auto& m : ec.members) {
        if (!m1 && s1.count(m.leaf)) m1 = &m;
        if (!m2 && s2.count(m.leaf)) m2 = &m;
      }
      if (m1 && m2) {
        push_unique_eq(
            MakePhysicalColAst(saved_leaf_cols[m1->leaf][m1->col_idx], ec.pos),
            MakePhysicalColAst(saved_leaf_cols[m2->leaf][m2->col_idx], ec.pos));

        // When several tables look up the same filtered key, the original
        // join already restricts the probe. Restrict the other build too,
        // so its remaining join keys can filter the probe scan earlier.
        if (!build.repeatable || ec.members.size() < 3) continue;
        const auto& key = saved_leaf_cols[m2->leaf][m2->col_idx].physical;
        // Halving the build saves two probe costs per row. Spend at most
        // one on the smaller index and one probing it from the build.
        if (ec.lookup && s1.count(ec.lookup->leaf) && build.is_leaf &&
            kBuildCost * ec.lookup->rows <= kProbeCost * build.rows &&
            (!reduction || ec.lookup->rows < reduction->rows)) {
          reduction = &*ec.lookup;
          build_key = key;
        } else if (!ec.lookup && build.rows <= build.base_rows / 2 &&
                   std::ranges::any_of(right_rel.keys, [&](const auto& dep) {
                     return dep.unique && dep.key.size() == 1 && dep.key.front() == key;
                   })) {
          ec.lookup = LookupFilter{right_rel.query, key, m2->leaf, build.rows};
        }
      }
    }

    // Consume direct equalities connecting s1 and s2.
    const auto plain_keys = eqs.size();
    std::vector<ExprAst> join_residuals;
    for (size_t i = 0; i < multi.size(); ++i) {
      auto& pi = multi[i];
      if (pi.consumed || in_equiv_class[i]) continue;
      if (pi.ast.kind == ExprKind::Binary && pi.ast.text == "=" && pi.ast.args.size() == 2 &&
          !pi.lhs_deps.empty() && !pi.rhs_deps.empty()) {
        if (IsSubsetSet(pi.lhs_deps, s1) && IsSubsetSet(pi.rhs_deps, s2)) {
          push_unique_eq(pi.ast.args[0], pi.ast.args[1]);
          pi.consumed = true;
          continue;
        }
        if (IsSubsetSet(pi.rhs_deps, s1) && IsSubsetSet(pi.lhs_deps, s2)) {
          push_unique_eq(pi.ast.args[1], pi.ast.args[0]);
          pi.consumed = true;
          continue;
        }
      }
      if (pi.synthetic_key_only) continue;
      if (IsSubsetSet(pi.deps, sunion)) {
        join_residuals.push_back(pi.ast);
        pi.consumed = true;
      }
    }

    if (reduction && eqs.size() > 1) {
      right_rel.query = right_rel.query.Join(reduction->query, {build_key}, {reduction->key}, JoinType::LeftSemi);
    } else {
      node.repeatable = tree_nodes[node.left].repeatable && build.repeatable && plain_keys > 0 &&
                        plain_keys == eqs.size() && join_residuals.empty();
    }
    return ExecuteInnerJoinPair(st, std::move(left_rel), std::move(right_rel), eqs, join_residuals);
  };

  Relation result = materialize(materialize, root_node);
  for (size_t i = 0; i < multi.size(); ++i) {
    if (!multi[i].consumed && !in_equiv_class[i] && !multi[i].synthetic_key_only) {
      leftover_preds.push_back(multi[i].ast);
    }
  }
  result.columns = std::move(source_order);
  return result;
}

}  // namespace quixote::sql
