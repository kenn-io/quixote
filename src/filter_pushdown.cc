// SPDX-License-Identifier: MIT
#include "filter_pushdown.h"
#include "column_pruning.h"
#include "column_range.h"
#include "kernels.h"
#include "query.h"
#include "scan_predicate.h"
#include "some_rows.h"
#include "sql/cardinality.h"
#include "stack_guard.h"
#include "window.h"
#include <algorithm>
#include <iterator>
#include <memory_resource>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

// A condition that rows of some part of the plan have to pass later on.
struct Condition {
  ExprPtr expr;
  // What it saves to drop a row before the grouping that the condition has passed, in comparisons of two numbers.
  // Zero above all groupings. There it is where the planner wanted it, and gets no copy.
  uint64_t saves;
  // Which one of those that Place() knows it comes from, and whether it still says all that this one does.
  size_t origin = 0;
  bool exact = true;
  bool holds = false;  // Constants of a step say that every row passes it there.
  // It has passed a window. Then it is tested below, whatever it drops: a row costs a window far more than any comparison.
  bool pays = false;
};
using Conditions = std::vector<Condition>;

ExprPtr Both(Op op, ExprPtr left, ExprPtr right) {
  auto expr = std::make_shared<BoundExpr>(BoundExpr{op, Type::Boolean, left->nullable || right->nullable});
  expr->left = std::move(left);
  expr->right = std::move(right);
  return expr;
}

// The condition over other columns, where `column` tells the new number of each, or none if it has no such column.
// A part of the condition that has to go makes it weaker: it still holds for every row for which the whole one does.
// A condition without any column stays where it is. It says nothing about a key, and an aggregate without keys gives
// a row also for an input that has none.
template <class F>
std::optional<ExprPtr> Over(const ExprPtr& condition, const F& column, bool* exact = nullptr) {
  CheckStack();
  if (condition->op == Op::And || condition->op == Op::Or) {
    auto left = Over(condition->left, column, exact), right = Over(condition->right, column, exact);
    if (left && right) return Both(condition->op, std::move(*left), std::move(*right));
    if (condition->op == Op::Or) return {};
    if (exact) *exact = false;
    return left ? std::move(left) : std::move(right);
  }
  bool any = false, all = true, same = true;
  VisitColumnRefs(*condition, [&](size_t c) {
    any = true;
    const auto other = column(c);
    all = all && other;
    same = same && other == c;
  });
  if (!any || !all) return {};
  if (same) return condition;
  return RemapColumns(condition, [&](size_t c) { return *column(c); });
}

// How long a condition takes for each row, in comparisons of two numbers, or none if it can take any time. Only what
// was measured is here: columns that are compared with constants or with each other.
std::optional<uint64_t> CostOf(const BoundExpr& expr) {
  CheckStack();
  constexpr uint64_t kText = 5, kLongList = 45;
  const auto plain = [](const std::shared_ptr<const BoundExpr>& e) { return !e || e->op == Op::Column || e->op == Op::Literal; };
  if (expr.op == Op::And || expr.op == Op::Or) {
    const auto left = CostOf(*expr.left), right = CostOf(*expr.right);
    return left && right ? std::optional(*left + *right) : std::nullopt;
  }
  if (!expr.left || !plain(expr.left) || !plain(expr.right) || !plain(expr.otherwise) || expr.left->type.is_nested()) return {};
  const bool text = expr.left->type.has_byte_offsets();
  switch (expr.op) {
    case Op::Equal: return text ? kText : 1;
    case Op::IsNull: return 1;
    case Op::Less: case Op::LessEqual: return text ? std::nullopt : std::optional<uint64_t>(1);
    case Op::Between: return text ? std::nullopt : std::optional<uint64_t>(2);
    case Op::IsIn: {
      const auto values = expr.membership->integers.size() + expr.membership->strings.size();
      return values <= 8 ? std::max<uint64_t>(values, 1) * (text ? kText : 1) : kLongList;
    }
    default: return {};
  }
}

struct RowCount { uint64_t all, passed; };

// Among a few rows from all over the table.
std::optional<RowCount> CountInSample(const Input& input, const std::vector<ExprPtr>& conditions) {
  constexpr uint64_t kSlices = 8, kSliceRows = 128;
  BoundPlan test;
  test.predicates = conditions;
  std::vector<bool> wanted(input.schema.fields.size());
  for (const auto& expr : conditions) VisitColumnRefs(*expr, [&](size_t c) { wanted[c] = true; });
  std::pmr::monotonic_buffer_resource memory;
  KernelScratch scratch(&memory);
  std::pmr::vector<uint32_t> selection(&memory);
  RowCount out{0, 0};
  const auto all = RowsInMemory(input);
  std::vector<uint64_t> begins;
  for (uint64_t slice = 0; slice < kSlices; ++slice) begins.push_back(all * slice / kSlices);
  const bool looked = VisitSomeRows(input, wanted, begins, kSliceRows, [&](size_t, std::span<const Column> columns, uint64_t row, uint64_t rows) {
    out.all += rows;
    out.passed += SelectRows(scratch, test, columns, row, rows, selection, nullptr).size();
  });
  return looked ? std::optional(out) : std::nullopt;
}

// Some rows of a file, for conditions of which the footers do not say how many rows they drop.
class RowsOfFile {
 public:
  RowsOfFile(const ScanPlan& scan, std::span<const ExprPtr> own, const Conditions& conditions, bool inside) {
    std::vector<bool> wanted(scan.schema().fields.size());
    const auto want = [&](const ExprPtr& expr) { VisitColumnRefs(*expr, [&](size_t c) { wanted[c] = true; }); };
    for (const auto& expr : own) want(expr);
    for (const auto& condition : conditions) want(condition.expr);
    try {
      places_ = scan.ReadSome(wanted, own, kRowsOfPlace, sql::MemoryOfFileLook().load(std::memory_order_relaxed), inside);
    } catch (const std::exception&) {
      places_.clear();  // If it matters, the query fails by itself.
    }
  }
  // The share of the rows passing all conditions but the last one that pass this one too. None if that are too few rows to tell, or if a
  // condition of the query fails on one.
  std::optional<double> ShareOfLast(std::vector<ExprPtr> conditions) const {
    const auto with = Passing(conditions);
    conditions.pop_back();
    const auto without = Passing(conditions);
    constexpr double kLeastRows = 16;
    return with && without && *without >= kLeastRows ? std::optional(*with / *without) : std::nullopt;
  }

 private:
  static constexpr uint32_t kRowsOfPlace = 1024;
  std::optional<double> Passing(const std::vector<ExprPtr>& conditions) const {
    BoundPlan test;
    test.predicates = conditions;
    std::pmr::monotonic_buffer_resource memory;
    KernelScratch scratch(&memory);
    std::pmr::vector<uint32_t> selection(&memory);
    double passing = 0.0;
    try {
      for (const auto& place : places_) {
        const auto rows = conditions.empty() ? place.rows : SelectRows(scratch, test, place.columns, 0, place.rows, selection, nullptr).size();
        passing += place.places * static_cast<double>(rows);
      }
    } catch (const std::exception&) {
      return {};
    }
    return passing;
  }
  std::vector<ScanPlan::SomeOfFile> places_;
};

// The copies that save time where the rows come from. A condition itself is tested once for each group, and its copy
// for each row. Some groupings take no longer than a few comparisons. So a copy has to drop many of the rows that `own`
// conditions and other copies leave, and that has to be known before.
std::vector<ExprPtr> ChooseCopies(const Input& input, const std::vector<ExprPtr>& own, const Conditions& conditions, bool below_join) {
  constexpr int kMostLooks = 4;  // Small queries notice each of them.
  constexpr uint64_t kMostCostInCalendar = 16;
  const bool in_memory = IsInMemory(input);
  auto tested = own;
  const auto count = [&]() -> std::optional<RowCount> {
    if (in_memory) return CountInSample(input, tested);
    // Rows that the footers do not rule out may all pass.
    const auto estimate = input.scan->EstimateScan(tested, std::vector<bool>(input.schema.fields.size()));
    return estimate ? std::optional<RowCount>({estimate->total_rows, estimate->surviving_rows}) : std::nullopt;
  };
  std::optional<uint64_t> before;  // How many rows pass so far.
  struct Undecided { ExprPtr expr; uint64_t cost, saves; };
  std::vector<Undecided> undecided;  // by the footers of a file
  int looks = 0;
  for (const auto& condition : conditions) {
    const auto& expr = condition.expr;
    const auto saves = condition.saves;
    const auto cost = CostOf(*expr);
    if (!saves || !cost || (in_memory ? *cost >= saves : !input.scan)) continue;
    if (++looks > kMostLooks) break;
    // The query can say it of both sides of a join, and then it comes twice.
    if (std::ranges::any_of(tested, [&](const auto& e) { return BoundExprEqual(e, expr); })) continue;
    if (!before && !own.empty()) {
      const auto rows = count();
      if (!rows) break;
      before = rows->passed;
    }
    tested.push_back(expr);
    const auto rows = count();
    if (!rows) {
      tested.pop_back();
      break;
    }
    if (!before) before = rows->all;
    const auto left = std::min(rows->passed, *before);
    // In a file, only the rows that are left are tested, and the others are not even read.
    if (left <= *before / 2 && *cost * (in_memory ? *before : left) < saves * (*before - left)) before = left;
    // A calendar is read in no time, and a join with a few of its days leaves few rows of a large table.
    else if (!(!in_memory && below_join && rows->all <= 4 * kRowsPerContext && *cost <= kMostCostInCalendar)) {
      tested.pop_back();
      if (!in_memory) undecided.push_back({expr, *cost, saves});
    }
  }
  // Some rows of the file may tell it of these. What the footers say comes first, in whatever order the conditions are: it leaves fewer rows,
  // and maybe too few for a look. That takes some milliseconds. It saves more here than before a join, so a tenth of the rows is enough.
  if (!undecided.empty() && *before >= sql::RowsWorthAFileLook().load(std::memory_order_relaxed) / 10) {
    // To read a third of the rows from all over the file takes as long as to group all, for that needs most of the pages.
    constexpr double kMost = 0.25;
    const RowsOfFile starts(*input.scan, own, conditions, false);
    std::optional<RowsOfFile> insides;
    for (const auto& [expr, cost, saves] : undecided) {
      tested.push_back(expr);
      const auto share = starts.ShareOfLast(tested);
      bool pays = share && *share <= kMost && static_cast<double>(cost) * *share < static_cast<double>(saves) * (1.0 - *share);
      if (pays) {
        if (!insides) insides.emplace(*input.scan, own, conditions, true);
        pays = insides->ShareOfLast(tested).value_or(0.0) <= kMost;
      }
      if (!pays) tested.pop_back();
    }
  }
  tested.erase(tested.begin(), tested.begin() + own.size());
  return tested;
}

void AddConjuncts(const ExprPtr& expr, Conditions& out) {
  CheckStack();
  if (expr->op == Op::And) {
    AddConjuncts(expr->left, out);
    AddConjuncts(expr->right, out);
  } else {
    out.push_back({expr, 0});
  }
}

// Whether the stage tests its conditions on the rows that it reads, and computes with those that pass.
bool Computes(const BoundPlan& stage) {
  return !stage.ExtendsRows() && !stage.single_row && !stage.row_limit && stage.order.empty();
}

// Whether the groups must all be there because a sum of decimals could fail. If all values fit their type, that takes a
// trillion rows of the largest ones, unless the type has more digits than that leaves. Doubles become infinite instead.
bool SumCanOverflow(const ExprPtr& value) {
  const auto op = BaseAggregateOp(value->op);
  return op == Op::Sum && value->type.id() == TypeId::Decimal128 &&
         (value->left->type.id() != TypeId::Decimal128 || value->left->type.precision() + 12 > value->type.precision());
}

// Whether something that the stage computes for a row can fail. A total that is too large is about a group. It is an error
// also in a group that nobody wants, because to test each row for that would take longer than most groupings.
bool CanFail(const BoundPlan& stage) {
  const auto fails = [](const ExprPtr& e) { return CanFailOnAnyRow(*e); };
  if (std::ranges::any_of(stage.predicates, fails)) return true;
  if (!stage.aggregate) return std::ranges::any_of(stage.values, fails);
  const auto overflows = [](const ExprPtr& e) { return MayOverflow(*e); };
  return GroupingCanFail(stage) || std::ranges::any_of(stage.keys, overflows) || std::ranges::any_of(stage.values, overflows);
}

bool ReadsColumns(const BoundExpr& expr) {
  bool any = false;
  VisitColumnRefs(expr, [&](size_t) { any = true; });
  return any;
}

// A value that is the same in every row, such as the year that a branch gives to all rows of its file.
bool IsConstant(const BoundExpr& expr) { return !ReadsColumns(expr) && !CanFailOnAnyRow(expr); }

// Whether a condition without columns holds.
bool Holds(const ExprPtr& condition) {
  BoundPlan test;
  test.predicates = {condition};
  std::pmr::monotonic_buffer_resource memory;
  KernelScratch scratch(&memory);
  std::pmr::vector<uint32_t> selection(&memory);
  return !SelectRows(scratch, test, {}, 0, 1, selection, nullptr).empty();
}

// What is left of a condition after its parts without columns are decided. Nothing if all of it is, and then `holds` says how.
// A part that is null passes no row, as one that is false. One that fails is an error only if there is a row, so it is left.
ExprPtr Undecided(const ExprPtr& condition, bool& holds) {
  CheckStack();
  if (!ReadsColumns(*condition) && !CanFailOnAnyRow(*condition)) {
    holds = Holds(condition);
    return nullptr;
  }
  if (condition->op != Op::And && condition->op != Op::Or) return condition;
  const bool both = condition->op == Op::And;
  bool left_holds = false, right_holds = false;
  auto left = Undecided(condition->left, left_holds), right = Undecided(condition->right, right_holds);
  if (left && right) return Both(condition->op, std::move(left), std::move(right));
  // Here at most one of them is left. What the other one says can be enough.
  const bool other = left ? right_holds : left_holds;
  if (left || right) {
    if (other == both) return left ? left : right;
    holds = other;
    return nullptr;
  }
  holds = both ? left_holds && right_holds : left_holds || right_holds;
  return nullptr;
}

// Whether the condition compares columns with constants or with each other. Then it needs all of them for every row, unlike a CASE.
bool Compares(const BoundExpr& e) {
  CheckStack();
  const auto plain = [](const ExprPtr& part) { return !part || part->op == Op::Column || part->op == Op::Literal; };
  switch (e.op) {
    case Op::Not: return Compares(*e.left);
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::Between: case Op::IsIn: case Op::IsNull: case Op::IsNotNull:
      return plain(e.left) && plain(e.right) && plain(e.otherwise);
    default: return false;
  }
}

bool OnlyCompares(const BoundExpr& e) {
  CheckStack();
  return e.op == Op::And || e.op == Op::Or ? OnlyCompares(*e.left) && OnlyCompares(*e.right) : Compares(e);
}

// Whether a stage that can fail may do so for a row that the condition on its columns drops. If only a value can fail that the condition
// needs as well, such as date_trunc('month', d) at the end of the calendar, then it fails for the row wherever the condition is tested,
// and to compute it once more for that takes time. Only for a + b in front of a grouping it is worth that, because the condition can drop
// many rows there.
bool FailsBeside(const BoundPlan& stage, const BoundExpr& condition) {
  const auto fails = [](const ExprPtr& e) { return e && CanFailOnAnyRow(*e); };
  if (!Compares(condition) || std::ranges::any_of(stage.predicates, fails)) return true;
  const auto& columns = stage.aggregate ? stage.keys : stage.values;
  const bool groups = stage.aggregate || stage.distinct != BoundPlan::Distinct::None;
  std::vector<bool> read(columns.size());
  VisitColumnRefs(condition, [&](size_t c) { if (c < read.size()) read[c] = true; });
  for (size_t c = 0; c < columns.size(); ++c) if ((!read[c] || (!groups && MayOverflow(*columns[c]))) && fails(columns[c])) return true;
  // What an aggregate computes for each row.
  return stage.aggregate && std::ranges::any_of(stage.values, [&](const ExprPtr& e) {
    return fails(e->left) || fails(e->right) || fails(e->otherwise) || std::ranges::any_of(e->fields, fails);
  });
}

// The steps that were asked so far. A plan has few, so a list is enough.
using Asked = std::vector<std::pair<const BoundPlan*, bool>>;
bool CanFail(const BoundPlan& stage, Asked& asked) {
  for (const auto& [plan, fails] : asked) if (plan == &stage) return fails;
  return asked.emplace_back(&stage, CanFail(stage)).second;
}

bool FailsBelowCondition(const JoinChild& part, bool tested, Asked& asked);

// Whether the step gives the columns of the one below it, and does nothing else.
bool DoesNothing(const BoundPlan& stage) {
  if (!stage.upstream || !stage.predicates.empty() || stage.aggregate || stage.distinct != BoundPlan::Distinct::None || stage.ExtendsRows() ||
      stage.single_row || stage.row_limit || stage.row_offset || !stage.order.empty() || stage.emit_row_position || stage.upstream->emit_row_position ||
      stage.hidden != stage.upstream->hidden) return false;
  const auto &fields = stage.schema.fields, &from = stage.upstream->schema.fields;
  if (fields.size() != from.size()) return false;
  for (size_t c = 0; c < fields.size(); ++c)
    if (stage.values[c]->op != Op::Column || stage.values[c]->column != c || fields[c].name != from[c].name || fields[c].nullable != from[c].nullable ||
        !(fields[c].type == from[c].type)) return false;
  return true;
}

class Pusher {
 public:
  // `fails` tells that a value below a condition can fail, and `copies` whether a grouping has so many rows that a copy of a condition can pay.
  explicit Pusher(bool fails, Asked asked = {}, bool copies = true) : fails_(fails), copies_(copies), asked_(std::move(asked)) {}
  JoinChild Run(const JoinChild& part) { return Place(part, {}, false).part; }

  // What the conditions on the left rows of a join say about its right rows. Those that fail it have keys that no left row has.
  static Conditions OnRightKeys(const JoinPlan& join) {
    Conditions out;
    AddOnKeys(KnownOf(join.left), *join.left.plan, join.left_keys, *join.right.plan, join.right_keys, out);
    return out;
  }

  // What conditions on the rows of a stage say about the rows that pass its own conditions.
  WaitingConditions Through(const BoundPlan& stage, const WaitingConditions& conditions) const {
    WaitingConditions below{{}, conditions.values};
    // A conversion of a column that a view makes can stand in the condition itself.
    const bool selects = Computes(stage) && !stage.aggregate && stage.distinct == BoundPlan::Distinct::None;
    const auto converts = [&](const auto& value) { return value->op != Op::Column && ConvertsColumn(*value); };
    if (!LetsThrough(stage) &&
        !(selects && std::ranges::all_of(stage.values, [&](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::AllMayHide) || converts(e); }))) return below;
    for (const auto& condition : conditions.exprs) {
      if (selects) {
        bool some = false;
        VisitColumnRefs(*condition, [&](size_t c) { some = some || (c < stage.values.size() && converts(stage.values[c])); });
        auto moved = some ? WithConversions(stage, condition) : nullptr;
        if (moved && FailsOnlyByValues(moved)) {
          below.Add(*condition, std::move(moved), WaitingConditions::Copy::Complete);
          continue;
        }
      }
      bool all = true;
      VisitColumnRefs(*condition, [&](size_t c) { all = all && (c >= WaitingConditions::kFirstValue || !stage.order.empty() || ColumnBelow(stage, c)); });
      auto moved = Below(stage, {condition, 0});
      below.Add(*condition, moved ? std::move(moved->expr) : nullptr, all ? WaitingConditions::Copy::Complete : WaitingConditions::Copy::Weaker);
    }
    return below;
  }

  // The same for a part that several readers share, after all of them. A row has to stay if one of them needs it.
  JoinChild RunShared(const JoinChild& part, const SharedResult* result) {
    const auto found = wanted_.find(result);
    if (recursion_ || found == wanted_.end()) return Run(part);
    const auto& expr = fails_ && FailsBelowCondition(part, true, asked_) ? found->second.all : found->second.expr;
    return expr ? Place(part, {{expr, 0}}, false).part : Run(part);
  }

 private:
  // Whether these need not be computed for a row that a later step drops. If one of them can fail, its error is none there.
  bool CanSkip(const std::vector<ExprPtr>& exprs) const {
    return fails_ || std::ranges::all_of(exprs, [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::AllMayHide); });
  }

  // The rows of a shared part that its readers want so far, or null if one of them wants all. `expr` leaves out conditions
  // that take long, and `all` has them, too, for a part with a value that can fail.
  struct Wanted { ExprPtr expr; uint64_t cost; ExprPtr all; };

  void AddReader(const SharedResult* result, const Conditions& conditions) {
    // All of them together are tested for each row, apart from what gets lost on the way down. More has no chance.
    constexpr uint64_t kMostCost = 64;
    uint64_t cost = 0;
    ExprPtr mine, every;
    for (const auto& condition : conditions) {
      if (fails_ && !CanFailOnAnyRow(*condition.expr)) every = every ? Both(Op::And, std::move(every), condition.expr) : condition.expr;
      const auto one = CostOf(*condition.expr);
      if (!one) continue;
      cost += *one;
      if (cost <= kMostCost) mine = mine ? Both(Op::And, std::move(mine), condition.expr) : condition.expr;
    }
    if (cost > kMostCost) mine = nullptr;
    const auto [at, first] = wanted_.try_emplace(result, Wanted{mine, cost, every});
    auto& all = at->second;
    if (!first && all.all && !(every && BoundExprEqual(all.all, every))) all.all = every ? Both(Op::Or, std::move(all.all), std::move(every)) : nullptr;
    if (first || !all.expr || (mine && BoundExprEqual(all.expr, mine))) return;
    all.cost += cost;
    all.expr = mine && all.cost <= kMostCost ? Both(Op::Or, std::move(all.expr), std::move(mine)) : nullptr;
  }

  // What a stage tests besides its own conditions.
  struct Tests {
    std::vector<ExprPtr> first;  // Before it computes anything.
    // After it has computed the columns that these read, and before all others. The second is the same with the values in
    // place of the columns.
    std::vector<std::pair<ExprPtr, ExprPtr>> computed;

    bool Empty() const { return first.empty() && computed.empty(); }
    // `above` is a condition on the columns of the stage, and `ahead` the same with the values in place of the columns. A
    // text that cannot fail is made for all rows and read twice, and not made twice for the rows that stay. For a number that
    // would take longer: a filter and a grouping compute one while they read the rows.
    void Add(const BoundPlan& stage, const ExprPtr& above, const Condition& ahead) {
      if (ahead.holds) return;
      const auto& columns = stage.aggregate ? stage.keys : stage.values;
      bool computes = false, fails = !ahead.exact || stage.emit_row_position;
      VisitColumnRefs(*above, [&](size_t c) {
        if (fails || c >= columns.size() || IsLeaf(*columns[c])) return;
        computes = computes || MakesText(*columns[c]);
        fails = CanFailOnAnyRow(*columns[c]);
      });
      const auto same = [&](const auto& e) { return BoundExprEqual(e, ahead.expr); };
      if (std::ranges::any_of(stage.predicates, same) || std::ranges::any_of(first, same) ||
          std::ranges::any_of(computed, [&](const auto& both) { return same(both.second); })) return;
      if (computes && !fails) computed.emplace_back(above, ahead.expr);
      else first.push_back(ahead.expr);
    }

    // Adds them to the stage. Those that read computed columns need a stage below it that computes these. But a condition
    // that can fail must be tested together with all others, since each of them can drop the row.
    void PutInto(BoundPlan& stage, const Schema& input) {
      std::ranges::move(first, std::back_inserter(stage.predicates));
      if (computed.empty()) return;
      if (std::ranges::any_of(stage.predicates, [](const auto& e) { return CanFailOnAnyRow(*e); })) {
        for (auto& both : computed) stage.predicates.push_back(std::move(both.second));
        return;
      }
      auto below = std::make_shared<BoundPlan>();
      const auto emit = [&](const ExprPtr& value) {
        const auto slot = below->values.size();
        below->values.push_back(value);
        // Nobody refers to these names.
        below->schema.fields.push_back({std::to_string(slot), value->type, value->nullable, {}});
        return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, value->type, value->nullable, slot});
      };
      // Every column of the input. Those that nobody reads go when the plan is pruned.
      std::vector<ExprPtr> passed;
      for (size_t c = 0; c < input.fields.size(); ++c)
        passed.push_back(emit(std::make_shared<const BoundExpr>(BoundExpr{Op::Column, input.fields[c].type, input.fields[c].nullable, c})));
      ExprCopies copies, read;
      auto& columns = stage.aggregate ? stage.keys : stage.values;
      std::vector<bool> wanted(columns.size());
      for (const auto& both : computed) VisitColumnRefs(*both.first, [&](size_t c) { wanted[c] = true; });
      for (size_t c = 0; c < columns.size(); ++c)
        columns[c] = wanted[c] && !IsLeaf(*columns[c]) ? emit(columns[c]) : ReplaceColumns(columns[c], passed, false, copies);
      if (stage.aggregate) for (auto& value : stage.values) value = ReplaceColumns(value, passed, false, copies);
      below->predicates = std::exchange(stage.predicates, {});
      for (const auto& both : computed) stage.predicates.push_back(ReplaceColumns(both.first, columns, false, read));
      below->upstream = std::move(stage.upstream);
      stage.upstream = std::move(below);
    }

   private:
    static bool MakesText(const BoundExpr& e) {
      CheckStack();
      return (e.type.has_byte_offsets() && !IsLeaf(e)) || (e.left && MakesText(*e.left)) || (e.right && MakesText(*e.right)) ||
             (e.otherwise && MakesText(*e.otherwise)) || std::ranges::any_of(e.fields, [](const auto& field) { return MakesText(*field); }) ||
             std::ranges::any_of(e.part_casts, [](const auto& cast) { return cast && MakesText(*cast); });
    }
    static bool IsLeaf(const BoundExpr& e) { return e.op == Op::Column || e.op == Op::Literal || e.op == Op::TypedNull; }
  };

  // A part of the plan in its new form. For each condition above it, `tested` tells whether all rows of the part pass it now.
  struct Placed { JoinChild part; std::vector<bool> tested; };

  // Every row that a condition drops may be left out of this part, and then it is no error either if a value fails for the
  // row. A condition that is above a value that can fail is tested before the lowest such value that it can reach. Above
  // that, no other test of it is necessary. If nothing can fail, a sum of integers in a group is an exception: if it is too
  // large in a group that is dropped anyway, there may be an error or none.
  Placed Place(const JoinChild& part, Conditions conditions, bool below_join) {
    CheckStack();
    // `later` are conditions on the rows that the stage gives.
    struct Stage { const BoundPlan* plan; Tests more; std::vector<ExprPtr> later = {}; bool changed = false; };
    std::vector<Stage> stages;
    struct Origin { size_t stage; ExprPtr expr; bool tested; };  // Those from above come first, without a stage.
    std::vector<Origin> origins;
    const auto above = conditions.size();
    for (auto& condition : conditions) condition.origin = origins.size(), condition.exact = true, origins.push_back({SIZE_MAX, condition.expr, false});
    struct Choice { size_t stage; ExprPtr above; Condition ahead; };  // `above` reads the columns of the stage. Without it the test comes later.
    std::vector<Choice> choices;
    for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
      Conditions below;
      const auto at = stages.size();
      stages.push_back({stage});
      // One that runs further down runs before the conditions here.
      if (CanSkip(stage->predicates)) {
        // Above rows that come as they are, a condition is only worth a copy if that saves something.
        const bool end = !stage->upstream && !part.input->join && !part.input->set_op && !part.input->shared && !part.input->iterate;
        if (!conditions.empty() && LetsThrough(*stage))
          for (const auto& condition : conditions)
            if (!end || condition.saves || IsGrouping(*stage))
              if (auto moved = Below(*stage, condition)) below.push_back(std::move(*moved));
        if (!conditions.empty()) {
          const bool reached = Computes(*stage) && LetsThrough(*stage), fails = fails_ && reached && CanFail(*stage, asked_);
          for (const auto& condition : conditions) {
            const bool here = reached && ((condition.pays && !IsGrouping(*stage)) || (fails && FailsBeside(*stage, *condition.expr)));
            if (auto ahead = here ? AheadOfValues(*stage, condition) : std::nullopt)
              choices.push_back({at, condition.expr, std::move(*ahead)});
            // It cannot pass a grouping by other keys, and need not pass one by its own. Still the window has less to do.
            else if (condition.pays && stage->order.empty() && !stage->emit_row_position && !CanFailOnAnyRow(*condition.expr))
              choices.push_back({at, nullptr, condition});
          }
        }
        if (!end && Computes(*stage)) {
          const auto first = below.size();
          for (const auto& predicate : stage->predicates) AddConjuncts(predicate, below);
          for (auto c = first; c < below.size(); ++c) below[c].origin = origins.size(), origins.push_back({at, below[c].expr, false});
        }
      }
      // Those that do not come along are only tested later. It takes time to adapt each one to the stages below.
      constexpr size_t kMostConditions = 16;
      if (!fails_ && below.size() > kMostConditions) below.erase(below.begin() + kMostConditions, below.end());
      conditions = std::move(below);
    }
    auto [input, tested] = PlaceInInput(part.input, conditions);
    for (size_t c = 0; c < conditions.size(); ++c) if (tested[c] && conditions[c].exact) origins[conditions[c].origin].tested = true;
    for (auto& choice : std::views::reverse(choices)) {
      auto& origin = origins[choice.ahead.origin];
      if (origin.tested) continue;
      if (choice.above) stages[choice.stage].more.Add(*stages[choice.stage].plan, choice.above, choice.ahead);
      else stages[choice.stage].later.push_back(choice.ahead.expr);
      origin.tested = choice.ahead.exact;
    }
    Placed out{{std::move(input), part.plan}, {}};
    for (size_t o = 0; o < above; ++o) out.tested.push_back(origins[o].tested);
    if (copies_ && Computes(*stages.back().plan)) {
      auto own = stages.back().plan->predicates;
      auto& more = stages.back().more.first;
      own.insert(own.end(), more.begin(), more.end());
      std::ranges::copy(ChooseCopies(*part.input, own, conditions, below_join), std::back_inserter(more));
    }
    for (const auto& origin : origins | std::views::drop(above)) if (origin.tested) stages[origin.stage].changed = true;
    if (std::ranges::none_of(stages, [](const auto& stage) { return stage.changed || !stage.more.Empty() || !stage.later.empty(); })) return out;
    out.part.plan = nullptr;
    for (size_t i = stages.size(); i-- > 0;) {
      auto copy = std::make_shared<BoundPlan>(*stages[i].plan);
      if (out.part.plan) copy->upstream = out.part.plan;
      if (stages[i].changed) {
        copy->predicates.clear();
        for (const auto& origin : origins) if (origin.stage == i && !origin.tested) copy->predicates.push_back(origin.expr);
      }
      stages[i].more.PutInto(*copy, copy->upstream ? copy->upstream->schema : part.input->schema);
      if (!stages[i].changed || !DoesNothing(*copy)) out.part.plan = std::move(copy);
      if (stages[i].later.empty()) continue;
      auto test = std::make_shared<BoundPlan>(BindInput(stages[i].plan->schema));
      test->hidden = stages[i].plan->hidden;
      test->predicates = std::move(stages[i].later);
      test->upstream = std::move(out.part.plan);
      out.part.plan = std::move(test);
    }
    return out;
  }

  // Tests the condition in the last step of a part, before it computes its values. False if that is not possible.
  bool TestAtEnd(JoinChild& part, const Condition& condition) {
    if (!Computes(*part.plan) || (part.plan->aggregate && part.plan->keys.empty())) return false;
    auto ahead = AheadOfValues(*part.plan, condition);
    if (!ahead || !ahead->exact) return false;
    Tests more;
    more.Add(*part.plan, condition.expr, *ahead);
    if (more.Empty()) return true;
    auto plan = std::make_shared<BoundPlan>(*part.plan);
    more.PutInto(*plan, plan->upstream ? plan->upstream->schema : part.input->schema);
    part.plan = std::move(plan);
    return true;
  }

  // Whether the stage gives the same for the rows that stay if others are missing, and cannot fail for these.
  bool LetsThrough(const BoundPlan& stage) const {
    if (stage.single_row || stage.row_limit) return false;
    if (stage.window) return stage.window->partition_keys > 0;  // Another partition changes nothing, and an error in one that nobody wants is none.
    if (stage.ExtendsRows()) return false;
    if (!stage.order.empty()) return true;
    if (!stage.aggregate) return CanSkip(stage.values);
    return !stage.keys.empty() && (fails_ || (!GroupingCanFail(stage) && std::ranges::none_of(stage.values, SumCanOverflow)));
  }

  // What it takes at least to group a row by these keys, in comparisons of two numbers.
  static uint64_t WorkForRow(const std::vector<std::shared_ptr<const BoundExpr>>& keys) {
    return std::ranges::any_of(keys, [](const auto& key) { return key->type.has_byte_offsets(); }) ? 48 : 4;
  }

  // The condition with what the stage computes in place of its columns.
  static ExprPtr WithConversions(const BoundPlan& stage, const ExprPtr& condition) {
    auto columns = stage.values;
    const auto numbered = RemapColumns(condition, [&](const ExprPtr& column) {
      if (column->column < WaitingConditions::kFirstValue) return column->column;
      columns.push_back(column);
      return columns.size() - 1;
    });
    ExprCopies copies;
    return ReplaceColumns(numbered, columns, false, copies);
  }

  // The column of the rows that a stage reads which it hands on as this one, or none if it computes it.
  static std::optional<size_t> ColumnBelow(const BoundPlan& stage, size_t c) {
    if (stage.window) return PartitionKey(stage, c, false);
    const auto& columns = stage.aggregate ? stage.keys : stage.values;
    // Only a column costs nothing to look at twice.
    if (c >= columns.size() || columns[c]->op != Op::Column || (IsGrouping(stage) && !SameInGroup(columns[c]->type))) return {};
    return columns[c]->column;
  }

  // The column of the rows before a window that it hands on as this one, or none if rows of a partition can differ in it. A window can leave
  // out the last columns of its input.
  static std::optional<size_t> PartitionKey(const BoundPlan& stage, size_t c, bool compares) {
    const auto& window = *stage.window;
    if (c >= stage.schema.fields.size() - window.functions.size()) return {};
    const auto below = window.pass_through.empty() ? c : window.pass_through[c];
    const auto keys = std::span(window.keys).first(window.partition_keys);
    if (std::ranges::find(keys, below, &BoundPlan::OrderKey::column) == keys.end() || !SameInGroup(stage.schema.fields[c].type, compares)) return {};
    return below;
  }

  static bool IsGrouping(const BoundPlan& stage) { return stage.aggregate || stage.distinct != BoundPlan::Distinct::None; }

  // The condition on the rows that the stage reads. None if it says something else there.
  std::optional<Condition> Below(const BoundPlan& stage, const Condition& condition) const {
    if (!stage.order.empty()) return condition;
    if (stage.window) {
      bool exact = condition.exact;
      auto expr = Over(condition.expr, [&, compares = OnlyCompares(*condition.expr)](size_t c) {
        return c >= WaitingConditions::kFirstValue ? std::optional(c) : PartitionKey(stage, c, compares);
      }, &exact);
      if (!expr) return {};
      return Condition{std::move(*expr), condition.saves, condition.origin, exact, false, true};
    }
    const bool groups = IsGrouping(stage);
    const auto saves = groups ? WorkForRow(stage.aggregate ? stage.keys : stage.values) : condition.saves;
    if (fails_ || (stage.upstream && stage.upstream->window)) {
      bool exact = condition.exact, waits = false;
      auto expr = WithValues(stage, condition.expr);
      VisitColumnRefs(*condition.expr, [&](size_t c) { waits = waits || c >= WaitingConditions::kFirstValue; });
      // Of a condition that reads totals, too, what it says about the keys.
      if (!expr && !waits && stage.aggregate)
        if (const auto keys = Over(condition.expr, [&](size_t c) { return c < stage.keys.size() ? std::optional(c) : std::nullopt; }, &exact)) expr = WithValues(stage, *keys);
      if (expr) return Condition{std::move(expr), saves, condition.origin, exact, false, condition.pays && !groups};
    }
    bool exact = condition.exact;
    auto expr = Over(condition.expr, [&](size_t c) { return c >= WaitingConditions::kFirstValue ? std::optional(c) : ColumnBelow(stage, c); }, &exact);
    if (!expr) return {};
    return Condition{std::move(*expr), saves, condition.origin, exact, false, condition.pays && !groups};
  }

  // A group of floating-point numbers can have both zeros, and shows one of them. Only a comparison says the same of both.
  static bool SameInGroup(const Type& type, bool compares = false) { return !type.is_nested() && (compares || !type.is_floating()); }

  // The whole condition over what the stage reads, with the values that the stage computes in place of its columns, such as
  // year(d), or the number that each branch of a UNION ALL gives its rows. Null if it reads something else, or gets too long.
  static ExprPtr WithValues(const BoundPlan& stage, const ExprPtr& condition) {
    const bool groups = IsGrouping(stage);
    const auto& columns = stage.aggregate ? stage.keys : stage.values;
    bool all = true, same = true;
    const bool compares = OnlyCompares(*condition);
    VisitColumnRefs(*condition, [&](size_t c) {
      all = all && c < columns.size() && !(groups && !SameInGroup(columns[c]->type, compares)) && !IsWholeColumn(*columns[c]);
      same = same && all && columns[c]->op == Op::Column && columns[c]->column == c;
    });
    if (!all) return nullptr;
    if (same) return condition;
    ExprCopies copies;
    auto expr = ReplaceColumns(condition, columns, false, copies);
    int room = 100;
    return IsShort(*expr, room) ? expr : nullptr;
  }

  // The same for the stage itself, which can test it before it computes its values. If one of these values fails in the
  // condition, the stage fails on the row anyway. But the condition itself must not fail: another one above can drop the row.
  // What it says about constants of the stage, such as the year of a file, is decided here.
  std::optional<Condition> AheadOfValues(const BoundPlan& stage, const Condition& condition) const {
    if (CanFailOnAnyRow(*condition.expr)) return {};
    auto ahead = Below(stage, condition);
    if (!ahead && condition.pays) if (auto expr = WithValues(stage, condition.expr)) ahead = Condition{std::move(expr), 0, condition.origin, condition.exact};
    if (ahead && ReadsConstant(stage, *condition.expr)) if (auto left = Undecided(ahead->expr, ahead->holds)) ahead->expr = std::move(left);
    return ahead;
  }

  static bool ReadsConstant(const BoundPlan& stage, const BoundExpr& condition) {
    bool any = false;
    if (!stage.aggregate && Computes(stage)) VisitColumnRefs(condition, [&](size_t c) { any = any || (c < stage.values.size() && IsConstant(*stage.values[c])); });
    return any;
  }

  struct PlacedInput { TreePtr<Input> input; std::vector<bool> tested; };

  PlacedInput PlaceInInput(const TreePtr<Input>& input, const Conditions& conditions) {
    if (input->shared) AddReader(input->shared.get(), conditions);
    if (input->iterate) recursion_ = true;
    if (!input->join && !input->set_op) return {input, std::vector<bool>(conditions.size())};
    // Readers that compute a part again, each for itself, have it as one input here.
    const auto known = conditions.empty() ? done_.find(input.get()) : done_.end();
    if (known != done_.end()) return {known->second.second, {}};
    auto out = input->join ? PlaceInJoin(input, conditions) : PlaceInSetOperation(input, conditions);
    if (conditions.empty()) done_.emplace(input.get(), std::pair{input, out.input});  // Keeps the address in use.
    return out;
  }

  PlacedInput PlaceInSetOperation(const TreePtr<Input>& input, const Conditions& conditions) {
    const auto& plan = *input->set_op;
    const bool all = plan.kind == SetKind::UnionAll;
    const auto inside = all ? conditions : Conditions{};
    auto left = Place(plan.left, inside, false), right = Place(plan.right, inside, false);
    std::vector<bool> tested(conditions.size());
    // If one side tests a condition, the other one does it as well. Then nobody has to do it above. But one about a constant of a side stays
    // there, too: a side that nobody wants goes as a whole later on, see MoveFiltersIntoUnions.
    if (all) for (size_t c = 0; c < conditions.size(); ++c)
      tested[c] = !ReadsConstant(*plan.left.plan, *conditions[c].expr) && !ReadsConstant(*plan.right.plan, *conditions[c].expr) &&
                  (left.tested[c] || right.tested[c]) && (left.tested[c] || TestAtEnd(left.part, conditions[c])) &&
                  (right.tested[c] || TestAtEnd(right.part, conditions[c]));
    if (Same(left.part, plan.left) && Same(right.part, plan.right)) return {input, std::move(tested)};
    return {std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left.part), std::move(right.part), plan.kind)), std::move(tested)};
  }

  PlacedInput PlaceInJoin(const TreePtr<Input>& input, const Conditions& conditions) {
    const auto& join = *input->join;
    const size_t left_columns = join.left.plan->schema.fields.size();
    const auto type = join.type;
    const bool only_right = type == JoinType::RightSemi || type == JoinType::RightAnti;
    // A side whose rows without a partner get nulls beside them has no row that the other side can do without.
    const bool left_free = type != JoinType::Right && type != JoinType::Full && !only_right;
    const bool right_free = type == JoinType::Inner || type == JoinType::Cross || type == JoinType::Right || only_right;
    Conditions left, right;
    std::vector<std::pair<size_t, size_t>> from_left_side, from_right_side;  // Which one of `conditions` is which one of a side.
    // The join tests fewer pairs then. One that aggregates over a range of time stays as it is, since a sum can fail.
    if ((!join.filter || CanSkip(join.filter->predicates)) && !(join.asof && join.asof->aggregates)) {
      for (size_t i = 0; i < conditions.size(); ++i) {
        const auto& condition = conditions[i];
        bool exact = true;
        const auto in = [&](bool is_right) {
          exact = true;
          return Over(condition.expr, [&](size_t c) -> std::optional<size_t> {
            if (!join.output_columns.empty()) c = join.output_columns.at(c);
            else if (only_right) c += left_columns;
            if ((c >= left_columns) != is_right) return {};
            return is_right ? c - left_columns : c;
          }, &exact);
        };
        if (auto expr = left_free ? in(false) : std::nullopt) {
          if (exact) from_left_side.push_back({i, left.size()});
          left.push_back({.expr = std::move(*expr), .saves = condition.saves, .pays = condition.pays});
        } else if (auto expr = right_free && !join.asof && !join.one_partner ? in(true) : std::nullopt) {
          if (exact) from_right_side.push_back({i, right.size()});
          right.push_back({.expr = std::move(*expr), .saves = condition.saves, .pays = condition.pays});
        }
      }
      // Rows whose keys no row of the other side can have never meet one, and they can come from a grouping as well.
      // This also holds for NOT IN, since the query counts the nulls among the keys beside the join.
      if (!join.asof) {
        const auto from_left = Known(*join.left.plan, left), from_right = Known(*join.right.plan, right);
        if (type == JoinType::Inner || type == JoinType::Left || type == JoinType::LeftSemi || type == JoinType::LeftAnti)
          AddOnKeys(from_left, *join.left.plan, join.left_keys, *join.right.plan, join.right_keys, right);
        if (type == JoinType::Inner || type == JoinType::Right || only_right)
          AddOnKeys(from_right, *join.right.plan, join.right_keys, *join.left.plan, join.left_keys, left);
      }
    }
    auto new_left = Place(join.left, left, true), new_right = Place(join.right, right, true);
    std::vector<bool> tested(conditions.size());
    for (const auto& [i, side] : from_left_side) tested[i] = new_left.tested[side];
    for (const auto& [i, side] : from_right_side) tested[i] = new_right.tested[side];
    if (Same(new_left.part, join.left) && Same(new_right.part, join.right)) return {input, std::move(tested)};
    auto plan = std::make_shared<JoinPlan>(join);
    plan->left = std::move(new_left.part);
    plan->right = std::move(new_right.part);
    return {std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan))), std::move(tested)};
  }

  // Conditions that hold for every row of a part, also by the joins below it that keep their left rows.
  static std::vector<ExprPtr> KnownOf(const JoinChild& part) {
    CheckStack();
    std::vector<ExprPtr> known;
    const auto* join = part.input->join.get();
    if (join && (join->type == JoinType::Inner || join->type == JoinType::Cross || join->type == JoinType::Left ||
                 join->type == JoinType::LeftSemi || join->type == JoinType::LeftAnti))
      for (const auto& condition : KnownOf(join->left)) {
        const auto& columns = join->output_columns;
        auto moved = Over(condition, [&](size_t c) -> std::optional<size_t> {
          if (columns.empty()) return c;
          const auto at = std::ranges::find(columns, c);
          if (at == columns.end()) return {};
          return at - columns.begin();
        });
        if (moved) known.push_back(std::move(*moved));
      }
    return Known(*part.plan, {}, std::move(known));
  }

  // Conditions that hold for every row that a plan gives: those `known` of the rows that it reads, those of its stages, and `later`
  // ones for all that matter.
  static std::vector<ExprPtr> Known(const BoundPlan& plan, const Conditions& later, std::vector<ExprPtr> known = {}) {
    std::vector<const BoundPlan*> stages;
    const auto* lowest = &plan;
    for (; lowest && !lowest->ExtendsRows(); lowest = lowest->upstream.get()) stages.push_back(lowest);
    if (lowest) known.clear();  // That stage makes rows of its own.
    for (const auto* stage : std::views::reverse(stages)) {
      if (stage->single_row) known.clear();  // It gives a row of nulls if it gets none.
      if (!Computes(*stage)) continue;  // It passes the columns on.
      Conditions own;
      for (const auto& predicate : stage->predicates) AddConjuncts(predicate, own);
      for (auto& condition : own) known.push_back(std::move(condition.expr));
      const auto& columns = stage->aggregate ? stage->keys : stage->values;
      std::vector<ExprPtr> out;
      for (const auto& condition : known) {
        const auto moved = Over(condition, [&](size_t c) -> std::optional<size_t> {
          const auto at = std::ranges::find_if(columns, [&](const auto& e) { return e->op == Op::Column && e->column == c; });
          if (at == columns.end() || (*at)->type.is_floating()) return {};
          return at - columns.begin();
        });
        if (moved && IsNonThrowingScanExpr(**moved)) out.push_back(*moved);
      }
      known = std::move(out);
    }
    for (const auto& condition : later) known.push_back(condition.expr);
    return known;
  }

  // Adds the conditions that read keys of one side alone, for the keys of the other side that have to equal them.
  static void AddOnKeys(const std::vector<ExprPtr>& known, const BoundPlan& plan, const std::vector<size_t>& keys,
                        const BoundPlan& other_plan, const std::vector<size_t>& other_keys, Conditions& out) {
    for (const auto& condition : known) {
      auto other = Over(condition, [&](size_t c) -> std::optional<size_t> {
        const auto key = std::ranges::find_if(keys, [&](size_t k) { return IsKeyAlias(plan, c, k); });
        if (key == keys.end() || plan.schema.fields[c].type.is_floating()) return {};
        const auto other_key = other_keys[key - keys.begin()];
        // An expression over a column without nulls does not look for any.
        if (!plan.schema.fields[c].nullable && other_plan.schema.fields[other_key].nullable) return {};
        return other_key;
      });
      if (other) out.push_back({std::move(*other), 0});
    }
  }

  static bool Same(const JoinChild& a, const JoinChild& b) { return a.input == b.input && a.plan == b.plan; }

  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
  std::unordered_map<const SharedResult*, Wanted> wanted_;
  const bool fails_, copies_;
  Asked asked_;
  bool recursion_ = false;  // Its rounds can read any shared part, and nobody looks into them here.
};

bool Tests(const BoundPlan* stage) {
  for (; stage; stage = stage->upstream.get())
    if (!stage->predicates.empty()) return true;
  return false;
}

bool ReadsManyRows(const Input& input) {
  CheckStack();
  if (input.join) return ReadsManyRows(*input.join->left.input) || ReadsManyRows(*input.join->right.input);
  if (input.set_op) return ReadsManyRows(*input.set_op->left.input) || ReadsManyRows(*input.set_op->right.input);
  const auto rows = input.table ? input.table->num_rows() : input.scan ? input.scan->EstimatedRows().value_or(0) : 0;
  return rows && rows >= RowsWorthFiltering();
}

// Whether there is such a step below a condition: a grouping of many rows, or a window with partitions. `tested` says that a condition is above
// this part. Most plans have none, and small queries notice what it takes to look for a place for each condition.
enum class Step { Grouping, Window };
bool IsBelowCondition(Step step, const JoinChild& part, bool tested) {
  CheckStack();
  for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
    // However few rows there are, or if nobody knows: to sort them takes longer than to test them.
    if (step == Step::Window && tested && stage->window && stage->window->partition_keys) return true;
    if (step == Step::Grouping && tested && (stage->aggregate || stage->distinct != BoundPlan::Distinct::None)) return ReadsManyRows(*part.input);
    tested = tested || !stage->predicates.empty();
  }
  if (const auto* join = part.input->join.get())
    return IsBelowCondition(step, join->left, tested || Tests(join->right.plan.get())) ||
           IsBelowCondition(step, join->right, tested || Tests(join->left.plan.get()));
  if (const auto* both = part.input->set_op.get())
    return IsBelowCondition(step, both->left, tested) || IsBelowCondition(step, both->right, tested);
  return false;
}

// The same for a value that can fail.
bool FailsBelowCondition(const JoinChild& part, bool tested, Asked& asked) {
  CheckStack();
  if (!part.input->join && !part.input->set_op && !tested && !part.plan->upstream) return false;
  for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
    if (tested && CanFail(*stage, asked)) return true;
    tested = tested || !stage->predicates.empty();
  }
  if (const auto* join = part.input->join.get()) return FailsBelowCondition(join->left, tested, asked) || FailsBelowCondition(join->right, tested, asked);
  if (const auto* both = part.input->set_op.get()) return FailsBelowCondition(both->left, tested, asked) || FailsBelowCondition(both->right, tested, asked);
  return false;
}
}  // namespace

namespace {
const BoundPlan& Bottom(const BoundPlan& plan) {
  const auto* stage = &plan;
  while (stage->upstream) stage = stage->upstream.get();
  return *stage;
}

bool IsUnionAll(const Input& input) { return input.set_op && input.set_op->kind == SetKind::UnionAll; }

// Whether it is a file or a UNION ALL that reads one.
bool ReadsFile(const Input& input) {
  CheckStack();
  if (IsUnionAll(input)) return ReadsFile(*input.set_op->left.input) || ReadsFile(*input.set_op->right.input);
  return input.scan && !IsInMemory(input);
}

// Whether nobody misses an error if this is not run at all. A value that nobody reads is none. But a condition that somebody
// wrote has to be tested, so neither it nor anything that is computed below it may fail. `tested` says that one is above.
// It also has to read nothing but tables and files: a subquery that is joined can have two rows for one value.
bool CanGo(const JoinChild& part, bool tested = false) {
  CheckStack();
  const auto can_fail = [](const auto& expr) { return CanFailOnAnyRow(*expr); };
  for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
    if (tested && (stage->aggregate || std::ranges::any_of(stage->values, can_fail))) return false;
    if (std::ranges::any_of(stage->predicates, can_fail)) return false;
    tested = tested || !stage->predicates.empty();
  }
  const auto& input = *part.input;
  return IsUnionAll(input) ? CanGo(input.set_op->left, tested) && CanGo(input.set_op->right, tested) : input.scan || input.table;
}

// Moves the conditions above a UNION ALL into its branches. One that only reads constants of a branch is decided here: the
// branch goes, or the condition does. The rows that pass any other have to be copied to come up through the union, so a
// condition that most rows pass is faster above it. Those only move if the footers of files rule out enough of the rows.
class UnionFilter {
 public:
  // Whether there is a condition right above such a union. Most plans have none.
  static bool Has(const JoinChild& part) {
    CheckStack();
    if (IsUnionAll(*part.input) && !Bottom(*part.plan).predicates.empty() && (ReadsFile(*part.input) || TestsConstant(part))) return true;
    if (const auto* join = part.input->join.get()) return Has(join->left) || Has(join->right);
    return part.input->set_op && (Has(part.input->set_op->left) || Has(part.input->set_op->right));
  }

  JoinChild Move(const JoinChild& part) {
    CheckStack();
    if (!part.input->join && !part.input->set_op) return part;
    if (auto moved = IsUnionAll(*part.input) && (ReadsFile(*part.input) || TestsConstant(part)) ? MoveDown(part) : std::nullopt) {
      Savings rows;
      if (Count(part, *moved, rows) && (!rows.tested || rows.spared > rows.tested / 4)) return std::move(*moved);
    }
    return {MoveInside(part.input), part.plan};
  }

 private:
  // Whether a condition above the union reads a column that is a constant in the first branch. Looking at all of them would
  // take longer than it saves if there are many.
  static bool TestsConstant(const JoinChild& part) {
    const auto* first = &part.input->set_op->left;
    while (IsUnionAll(*first->input) && PassesOn(*first->plan) && !first->plan->upstream) first = &first->input->set_op->left;
    bool any = false;
    for (const auto& predicate : Bottom(*part.plan).predicates)
      VisitColumnRefs(*predicate, [&](size_t c) { any = any || (c < first->plan->values.size() && IsConstant(*first->plan->values[c])); });
    return any;
  }

  // The part with the conditions of its first stage in the branches of the union that it reads, or none if it has nothing
  // to move.
  std::optional<JoinChild> MoveDown(const JoinChild& part) {
    CheckStack();
    if (!IsUnionAll(*part.input) || !Computes(Bottom(*part.plan))) return {};
    std::vector<ExprPtr> moved, kept;
    for (const auto& predicate : Bottom(*part.plan).predicates) Split(predicate, moved, kept);
    if (moved.empty()) return {};
    BoundPlan bottom = Bottom(*part.plan);
    bottom.predicates = std::move(kept);
    // A column that only the conditions read does not come up through the union any more.
    const auto [columns, narrowed] = Narrow(bottom, part.input->schema.fields.size());
    const auto branch = [&](const JoinChild& from) {
      auto tested = Test(from, moved, columns);
      auto down = MoveDown(tested);
      return down ? std::move(*down) : Move(tested);
    };
    const auto& both = *part.input->set_op;
    auto left = branch(both.left), right = branch(both.right);
    Schema schema{{}, part.input->schema.metadata};
    for (const auto c : columns) schema.fields.push_back(part.input->schema.fields[c]);
    return JoinChild{std::make_shared<Input>(std::move(schema), std::make_shared<const SetPlan>(std::move(left), std::move(right), both.kind)),
                     WithBottom(part.plan, narrowed)};
  }

  // The rows of the branches that get a condition, and how many are not read any more, in those or in others.
  struct Savings { uint64_t tested = 0, spared = 0; };

  // False if that is not known.
  static bool Count(const JoinChild& before, const JoinChild& after, Savings& rows) {
    CheckStack();
    const auto& input = *before.input;
    if (after.input != before.input && !IsUnionAll(*after.input) && after.input->table) {  // The branch is gone.
      rows.spared += RowsRead(input).value_or(0);
      return true;
    }
    if (IsUnionAll(input))
      return Count(input.set_op->left, after.input->set_op->left, rows) && Count(input.set_op->right, after.input->set_op->right, rows);
    if (Conditions(*after.plan) == Conditions(*before.plan)) return true;
    const auto all = RowsRead(input);
    if (!all) return false;
    rows.tested += *all;
    if (!ReadsFile(input)) return true;
    const auto left = [&](const JoinChild& part) {
      return part.input->scan->EstimateScan(Bottom(*part.plan).predicates, std::vector<bool>(input.schema.fields.size()));
    };
    // Not every kind of file has footers that say it.
    const auto now = left(before), then = left(after);
    if (now && then) rows.spared += now->surviving_rows - std::min(now->surviving_rows, then->surviving_rows);
    return true;
  }

  static size_t Conditions(const BoundPlan& plan) {
    size_t all = 0;
    for (const auto* stage = &plan; stage; stage = stage->upstream.get()) all += stage->predicates.size();
    return all;
  }

  // The rows of the tables and files below, or none if there is something else.
  static std::optional<uint64_t> RowsRead(const Input& input) {
    CheckStack();
    if (IsInMemory(input)) return RowsInMemory(input);
    if (input.scan) return input.scan->EstimatedRows();
    if (!input.join && !input.set_op) return {};
    const auto left = RowsRead(input.join ? *input.join->left.input : *input.set_op->left.input);
    const auto right = RowsRead(input.join ? *input.join->right.input : *input.set_op->right.input);
    return left && right ? std::optional(*left + *right) : std::nullopt;
  }

  // A condition that can fail stays, since a branch would test it for rows that another condition here drops.
  static void Split(const ExprPtr& expr, std::vector<ExprPtr>& moved, std::vector<ExprPtr>& kept) {
    CheckStack();
    if (expr->op == Op::And) {
      Split(expr->left, moved, kept);
      Split(expr->right, moved, kept);
    } else {
      (ReadsColumns(*expr) && !CanFailOnAnyRow(*expr) ? moved : kept).push_back(expr);
    }
  }

  static std::shared_ptr<const BoundPlan> WithBottom(const std::shared_ptr<const BoundPlan>& plan, const std::shared_ptr<const BoundPlan>& bottom) {
    CheckStack();
    if (!plan->upstream) return bottom;
    auto copy = std::make_shared<BoundPlan>(*plan);
    copy->upstream = WithBottom(plan->upstream, bottom);
    return copy;
  }

  // A branch with these columns and no rows. A file is not opened for it.
  static JoinChild Nothing(const Schema& schema, const std::vector<size_t>& columns) {
    Schema left{{}, schema.metadata};
    for (const auto c : columns) left.fields.push_back(schema.fields[c]);
    auto plan = std::make_shared<BoundPlan>(BindInput(left));
    return {std::make_shared<Input>(Table::FromBatches(std::move(left), {})), std::move(plan)};
  }

  // These columns of the branch, for those of its rows that pass the conditions on its output.
  static JoinChild Test(const JoinChild& branch, const std::vector<ExprPtr>& conditions, const std::vector<size_t>& columns) {
    const auto& plan = *branch.plan;
    std::shared_ptr<BoundPlan> out;
    std::vector<ExprPtr> later;  // Those on a value that the branch computes.
    // A scan would test them before a condition of the branch that can fail, and hide the error.
    if (Computes(plan) && !plan.aggregate && plan.distinct == BoundPlan::Distinct::None &&
        std::ranges::none_of(plan.predicates, [](const auto& own) { return CanFailOnAnyRow(*own); })) {
      out = std::make_shared<BoundPlan>(plan);
      for (const auto& condition : conditions) {
        bool plain = true;
        VisitColumnRefs(*condition, [&](size_t c) { plain = plain && (plan.values.at(c)->op == Op::Column || IsConstant(*plan.values.at(c))); });
        if (!plain) {
          later.push_back(condition);
          continue;
        }
        ExprCopies copies;
        const auto own = ReplaceColumns(condition, plan.values, false, copies);
        bool holds = false;
        if (auto left = Undecided(own, holds)) {
          // Where a value can fail, the branch has it already.
          if (std::ranges::none_of(out->predicates, [&](const auto& e) { return BoundExprEqual(e, left); })) out->predicates.push_back(std::move(left));
        } else if (holds) continue;
        else if (!CanGo(branch)) out->predicates.push_back(own);
        else return Nothing(plan.schema, columns);
      }
    } else {
      later = conditions;
    }
    if (!later.empty()) {
      auto above = std::make_shared<BoundPlan>(BindInput(plan.schema));
      above->predicates = std::move(later);
      above->upstream = out ? std::move(out) : branch.plan;
      out = std::move(above);
    }
    const auto values = std::move(out->values);
    out->values.clear();
    out->schema.fields.clear();
    for (const auto c : columns) {
      out->values.push_back(values[c]);
      out->schema.fields.push_back(plan.schema.fields[c]);
    }
    return {branch.input, std::move(out)};
  }

  TreePtr<Input> MoveInside(const TreePtr<Input>& input) {
    const auto known = done_.find(input.get());
    if (known != done_.end()) return known->second.second;
    TreePtr<Input> out = input;
    if (const auto* join = input->join.get()) {
      auto left = Move(join->left), right = Move(join->right);
      if (left.input != join->left.input || right.input != join->right.input) {
        auto plan = std::make_shared<JoinPlan>(*join);
        plan->left = std::move(left);
        plan->right = std::move(right);
        out = std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
      }
    } else if (const auto* both = input->set_op.get()) {
      auto left = Move(both->left), right = Move(both->right);
      if (left.input != both->left.input || right.input != both->right.input)
        out = std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), both->kind));
    }
    done_.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  // Readers that compute a part again, each for itself, have it as one input here.
  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
};
}  // namespace

WaitingConditions BelowStages(std::span<const std::shared_ptr<const BoundPlan>> stages, WaitingConditions conditions) {
  const Pusher pusher(false);
  for (const auto& stage : stages) {
    if (conditions.empty()) break;
    // The stage's own conditions come first, and nothing here copies them.
    WaitingConditions own;
    for (const auto& predicate : stage->predicates) own.Add(*predicate, nullptr, WaitingConditions::Copy::Weaker);
    conditions = own.closed ? WaitingConditions{} : pusher.Through(*stage, conditions);
  }
  return conditions;
}

WaitingConditions BesideRow(const JoinPlan& join, const BoundPlan& above, const WaitingConditions& later, const std::shared_ptr<OnlyRow>& row) {
  WaitingConditions out{{}, later.values};
  const bool every_pair = join.type == JoinType::Inner || join.type == JoinType::Cross;
  // The other joins give right rows that have no left one, which are more if a left row is missing. One that adds up a range of
  // time can fail.
  if ((!every_pair && join.type != JoinType::Left && join.type != JoinType::LeftSemi && join.type != JoinType::LeftAnti) ||
      (join.asof && join.asof->aggregates)) return out;
  const size_t left_columns = join.left.plan->schema.fields.size();
  // `output` tells whether the condition reads the rows that the join gives, and not all columns of both sides.
  const auto add = [&](const ExprPtr& condition, bool output) {
    if (out.closed) return;
    bool all = true, reads_value = false;
    const auto place = [&](size_t c) -> std::optional<size_t> {
      if (c >= WaitingConditions::kFirstValue) return c;
      if (output && !join.output_columns.empty()) c = join.output_columns.at(c);
      if (c < left_columns) return c;
      if (!row) return {};
      c -= left_columns;
      auto value = std::ranges::find_if(out.values, [&](const auto& v) { return v.row == row && v.column == c; });
      if (value == out.values.end()) {
        row->Want(c);
        value = out.values.insert(value, {row, c});
      }
      return WaitingConditions::kFirstValue + (value - out.values.begin());
    };
    VisitColumnRefs(*condition, [&](size_t c) {
      const auto at = place(c);
      all = all && at;
      reads_value = reads_value || (at && *at >= WaitingConditions::kFirstValue);
    });
    // One that reads the rows alone is tested where the planner wanted it.
    auto moved = all && reads_value ? RemapColumns(condition, [&](size_t c) { return *place(c); }) : nullptr;
    if (moved && !FailsOnlyByValues(moved)) moved = nullptr;
    out.Add(*condition, std::move(moved), WaitingConditions::Copy::Complete);
  };
  // For a condition that says nothing about the left rows of the join, but can fail.
  const auto pass = [&](const std::vector<ExprPtr>& conditions) {
    for (const auto& condition : conditions) out.Add(*condition, nullptr, WaitingConditions::Copy::Weaker);
  };
  const auto add_all = [&](const std::vector<ExprPtr>& conditions, bool output) {
    Conditions parts;
    for (const auto& condition : conditions) AddConjuncts(condition, parts);
    for (const auto& part : parts) add(part.expr, output);
  };
  if (join.filter && every_pair) add_all(join.filter->predicates, false);
  else if (join.filter) pass(join.filter->predicates);
  if (Computes(above)) add_all(above.predicates, true);
  else pass(above.predicates);
  for (const auto& condition : Pusher(false).Through(above, later).exprs) add(condition, true);
  return out;
}

WaitingConditions OnRightRows(const JoinPlan& join, const BoundPlan& above, const WaitingConditions& later) {
  WaitingConditions out{{}, later.values};
  // In place of a right row that is missing, an as-of join would take another one. And a join that allows a left row one partner
  // would not see that there are two.
  if (later.empty() || join.asof || join.one_partner) return out;
  // Rows of one side come out of these with NULLs in place of the other one.
  const bool pads_right = join.type == JoinType::Left || join.type == JoinType::Full;
  const bool pads_left = join.type == JoinType::Right || join.type == JoinType::Full;
  if (!pads_left && !pads_right && join.type != JoinType::Inner && join.type != JoinType::Cross) return out;
  if (join.filter) for (const auto& condition : join.filter->predicates) out.Add(*condition, nullptr, WaitingConditions::Copy::Weaker);
  for (const auto& condition : above.predicates) out.Add(*condition, nullptr, WaitingConditions::Copy::Weaker);
  const auto &left = join.left.plan->schema.fields, &right = join.right.plan->schema.fields;
  // A key can be a copy of a column beside it, or that column for some rows and missing for the others, which have no partner.
  const auto same = [&](size_t a, size_t b) {
    const auto& values = join.left.plan->values;
    if (a == b) return true;
    if (join.left.plan->aggregate || std::max(a, b) >= values.size()) return false;
    const auto& key = values[a]->op == Op::IfElse && values[a]->otherwise->op == Op::TypedNull ? *values[a]->right : *values[a];
    return key.op == Op::Column && values[b]->op == Op::Column && key.column == values[b]->column;
  };
  for (const auto& condition : Pusher(false).Through(above, later).exprs) {
    // A key of the left row is that of each right row that it meets. Zeros are equal and differ.
    bool reads_left = false, reads_right = false, all = true;
    const auto place = [&](size_t c) -> std::optional<size_t> {
      if (c >= WaitingConditions::kFirstValue) return c;
      if (!join.output_columns.empty()) c = join.output_columns.at(c);
      if (c >= left.size()) {
        reads_right = true;
        return c - left.size();
      }
      reads_left = true;
      for (size_t k = 0; k < join.left_keys.size(); ++k)
        if (const auto r = join.right_keys[k]; same(join.left_keys[k], c) && left[c].type == right[r].type && !left[c].type.is_floating()) return r;
      return {};
    };
    VisitColumnRefs(*condition, [&](size_t c) { all = place(c) && all; });
    // A row that is dropped here fails the condition with each left row. But the left row stays and may get NULLs, and it must
    // not pass with these. With both sides in one condition that is hard to say.
    const bool sure = !(reads_left && reads_right) && (!(reads_left ? pads_left : pads_right) || RefusesNulls(condition));
    auto moved = all && sure ? RemapColumns(condition, [&](size_t c) { return *place(c); }) : nullptr;
    out.Add(*condition, std::move(moved), WaitingConditions::Copy::Complete);
  }
  return out;
}

void AddRightKeys(const JoinPlan& join, WaitingConditions& conditions) {
  for (auto& condition : Pusher::OnRightKeys(join)) {
    const auto& expr = *condition.expr;
    conditions.Add(expr, std::move(condition.expr), WaitingConditions::Copy::Weaker);
  }
}

bool DropsMany(const Input& input, const std::vector<ExprPtr>& own, const std::vector<ExprPtr>& conditions) {
  // To test a row in the scan took 68 instructions with one condition, and to give it to a join and to test it there 170.
  constexpr double kMostLeft = 0.6;
  if (IsInMemory(input)) {
    auto all = own;
    const auto before = own.empty() ? std::nullopt : CountInSample(input, own);
    all.insert(all.end(), conditions.begin(), conditions.end());
    const auto after = CountInSample(input, all);
    return !after || static_cast<double>(after->passed) <= kMostLeft * static_cast<double>(before ? before->passed : after->all);
  }
  return !input.scan || sql::EstimateShare(*input.scan, own, conditions) <= kMostLeft;
}

void MoveFiltersIntoUnions(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (!UnionFilter::Has(root) && std::ranges::none_of(producers, [](const auto& p) { return UnionFilter::Has({p.input, p.plan}); })) return;
  UnionFilter filter;
  root = filter.Move(root);
  for (auto& producer : producers) {
    auto part = filter.Move({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}

std::atomic<uint64_t>& RowsWorthFiltering() {
  static std::atomic<uint64_t> rows{kRowsPerContext};
  return rows;
}

void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers) {
  // The readers of a shared part can have conditions on it.
  Asked asked;
  const bool fails = FailsBelowCondition(root, false, asked) ||
      std::ranges::any_of(producers, [&](const auto& p) { return FailsBelowCondition({p.input, p.plan}, true, asked); });
  const auto below = [&](Step step) {
    return IsBelowCondition(step, root, false) ||
           std::ranges::any_of(producers, [&](const auto& p) { return IsBelowCondition(step, {p.input, p.plan}, true); });
  };
  const bool copies = fails || below(Step::Grouping);
  if (!copies && !below(Step::Window)) return;
  Pusher pusher(fails, std::move(asked), copies);
  root = pusher.Run(root);
  // A part comes before those that read it.
  for (auto& producer : std::views::reverse(producers)) {
    auto part = pusher.RunShared({producer.input, producer.plan}, producer.result.get());
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}
}  // namespace quixote::detail
