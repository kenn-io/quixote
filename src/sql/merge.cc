// SPDX-License-Identifier: MIT
//
// MERGE. The statement becomes one ordinary query, whose rows are the changes to the table (TableChanges):
//
//   1. A join of the table, with the place of each row, and the source. Which rows without a match it keeps
//      depends on the clauses. Their conditions give each row the first clause that takes it.
//   2. A SELECT over that for each clause, with the names that the clause can see. So a conversion can fail only
//      for its rows. The engine computes the join once for all of them.
//
// ApplyChanges in rewrite.cc makes the new version of the table from that.
#include <algorithm>
#include <array>
#include <ranges>
#include <utility>

#include "batch.h"
#include "expression.h"
#include "query.h"
#include "sql/rewrite.h"

namespace quixote::sql {
namespace {
using Clause = MergeClauseAst;
using Rows = Clause::Rows;
using Action = Clause::Action;

constexpr const char* kPlace = "__qx_place";

std::string ValueName(size_t column) { return "__qx_value" + std::to_string(column); }

std::string_view Written(Rows rows) {
  return rows == Rows::Matched ? "WHEN MATCHED" : rows == Rows::NotMatched ? "WHEN NOT MATCHED" : "WHEN NOT MATCHED BY SOURCE";
}

// Whether a clause needs the rows of its kind: it changes something, or its condition reads them.
bool Reads(const Clause& c) { return c.action != Action::Nothing || c.condition; }

ExprAst PhysicalColumn(const std::string& physical, Position pos) {
  ExprAst out;
  out.kind = ExprKind::Column;
  out.pos = pos;
  out.text = out.physical = physical;
  return out;
}

ExprAst BooleanLiteral(bool value, Position pos) {
  ExprAst out;
  out.kind = ExprKind::Boolean;
  out.pos = pos;
  out.flag = value;
  return out;
}

// A column that no query can name.
ColumnRef Unnamed(const std::string& physical, Type type, bool nullable) {
  return {"", "", "", "", physical, std::move(type), nullable, true};
}

std::shared_ptr<TableRefAst> PlannedTable(Relation rel, Position pos) {
  auto out = std::make_shared<TableRefAst>();
  out->pos = pos;
  out->planned = std::make_shared<const Relation>(std::move(rel));
  return out;
}

// Adds a column that is null only in rows that the other side of a join has alone.
std::string AddMark(PlannerState& st, Relation& rel) {
  auto name = st.FreshCol("__side");
  std::vector<Expr> all;
  for (const auto& c : rel.columns) all.push_back(Col(c.physical));
  all.push_back(Lit(true).Alias(name));
  rel = {rel.query.Select(std::move(all)), std::move(rel.columns)};
  rel.columns.push_back(Unnamed(name, Type::Boolean, false));
  return name;
}

// The rows that a MERGE looks at, each with the number of the clause that takes it.
class TakenRows {
 public:
  TakenRows(PlannerState& st, const MergeAst& merge, bool places) : st_(st), merge_(merge) {
    for (const auto& c : merge.clauses) {
      if (Reads(c)) (c.rows == Rows::Matched ? pairs_ : c.rows == Rows::NotMatched ? source_alone_ : target_alone_) = true;
    }
    Join(places);
    AddClauses();
  }

  // What one clause makes of its rows.
  Query Changes(size_t clause, std::vector<SelectItemAst> items) const {
    const auto& c = merge_.clauses[clause];
    Relation rows{rel_.query.Filter(Col(taken_by_).Equal(Lit(static_cast<int64_t>(clause)))), Visible(c.rows)};
    for (const auto& column : rel_.columns)
      if (column.folded_name.empty()) rows.columns.push_back(column);
    items.insert(items.begin(), {{PlaceOf(c), kPlace}, {BooleanLiteral(c.action == Action::Delete, c.pos), "__qx_removed"}});
    return PlanQuery(st_, SelectFrom(PlannedTable(std::move(rows), c.pos), std::move(items), std::nullopt, c.pos)).query;
  }
  // An expression of a clause with its names settled: each is a column that the clause can see, and none can mean
  // an output of the SELECT that the expression becomes a part of.
  ExprAst Settled(const Clause& clause, ExprAst expr) const {
    if (clause.rows != Rows::Matched) {
      const auto& seen = clause.rows == Rows::NotMatched ? source_ : target_;
      const auto& other = clause.rows == Rows::NotMatched ? target_ : source_;
      ForEachColumn(std::as_const(expr), [&](const ExprAst& column) {
        if (ScopeHas(seen, column) || !ScopeHas(other, column) || IsCurrentDateOrTimestamp(column)) return;
        Fail(column.pos, (column.qualifier.empty() ? "" : column.qualifier + ".") + column.text + " has no value in " +
                             std::string(Written(clause.rows)) + ", where a row of the " +
                             (clause.rows == Rows::NotMatched ? "source" : "table") + " stands alone");
      });
    }
    SettleOnNames(st_, expr, {{rel_.query, Visible(clause.rows)}}, {0});
    return expr;
  }
  // A column of the row in the target.
  ExprAst Old(size_t column, Position pos) const { return PhysicalColumn(target_.at(column).physical, pos); }

 private:
  bool Has(Rows rows) const {
    return rows == Rows::Matched ? pairs_ : rows == Rows::NotMatched ? source_alone_ : target_alone_;
  }

  void Join(bool places) {
    Relation target{*st_.rewrite_source, {}};
    target.query = RenameToFresh(st_, target.query, merge_.alias, target.columns);
    if (places) {
      auto& place = target.columns.back();
      place_ = place.physical;
      place = Unnamed(place_, place.type, place.nullable);
    }
    {
      SelectAst from;  // for the conditions of the joins in the source
      from.from = merge_.source;
      RefuseHostCallsOutsideItems(st_, from);
      RefuseHostCalls(st_, merge_.on, "ON");
    }
    Relation source = PlanFromClause(st_, merge_.source.get());
    target_ = target.columns;
    source_ = source.columns;
    if (std::ranges::find(source_, detail::FoldAscii(merge_.alias), &ColumnRef::folded_qualifier) != source_.end())
      Fail(merge_.pos, "the table and a table in the source are both called " + merge_.alias + "; give one of them an alias");

    TableRefAst join;
    join.kind = TableRefKind::Join;
    join.pos = merge_.pos;
    join.on = merge_.on;
    join.join_type = source_alone_ && target_alone_    ? JoinType::Full
                     : !source_alone_ && !target_alone_ ? JoinType::Inner
                     : pairs_                           ? JoinType::Left
                                                        : JoinType::LeftAnti;
    // Rows of the table that stand alone are found by a mark that the source has in every row. Those of the source
    // need none, because the place of a row is never null.
    if (target_alone_ && (source_alone_ || pairs_)) mark_ = AddMark(st_, source);
    const bool target_first = target_alone_ && !source_alone_;
    join.left = PlannedTable(target_first ? target : source, merge_.pos);
    join.right = PlannedTable(target_first ? source : target, merge_.pos);
    SetNesting(join);
    rel_ = PlanFromClause(st_, &join);
  }

  // Which rows of the join are those that clauses for `rows` can take, or nothing if all are.
  std::optional<Expr> AreOf(Rows rows) const {
    if (int{pairs_} + int{source_alone_} + int{target_alone_} < 2) return {};
    if (rows == Rows::NotMatched) return Col(place_).IsNull();
    if (rows == Rows::NotMatchedBySource) return Col(mark_).IsNull();
    if (!target_alone_) return Col(place_).IsNotNull();
    return source_alone_ ? Col(place_).IsNotNull().And(Col(mark_).IsNotNull()) : Col(mark_).IsNotNull();
  }

  // The columns that a clause for `rows` can name.
  std::vector<ColumnRef> Visible(Rows rows) const {
    std::vector<ColumnRef> out;
    for (const auto& c : rel_.columns) {
      const auto of = [&](const auto& side) { return std::ranges::find(side, c.physical, &ColumnRef::physical) != side.end(); };
      if (!c.folded_name.empty() && ((rows != Rows::NotMatched && of(target_)) || (rows != Rows::NotMatchedBySource && of(source_))))
        out.push_back(c);
    }
    return out;
  }

  void AddClauses() {
    std::vector<std::vector<std::pair<std::optional<Expr>, Expr>>> choices(3);  // for each kind of rows
    const auto none = LitNull(Type::Int64);
    for (size_t i = 0; i < merge_.clauses.size(); ++i) {
      const auto& clause = merge_.clauses[i];
      std::optional<Expr> condition;
      if (clause.condition) {
        RefuseHostCalls(st_, *clause.condition, "the condition of a WHEN clause");
        const auto settled = DecorrelateScalarSubqueries(st_, rel_, Settled(clause, *clause.condition));
        auto bound = BindExpr(st_, settled, rel_.columns, nullptr, nullptr, Type::Boolean);
        condition = CoerceTo(st_, std::move(bound), Type::Boolean, settled.pos).expr;
      }
      choices[static_cast<size_t>(clause.rows)].emplace_back(
          std::move(condition), clause.action == Action::Nothing ? none : Lit(static_cast<int64_t>(i)));
    }
    Expr taken = none;
    for (const auto rows : {Rows::Matched, Rows::NotMatched, Rows::NotMatchedBySource}) {
      if (!Has(rows)) continue;
      Expr first = none;
      for (auto& [condition, number] : choices[static_cast<size_t>(rows)] | std::views::reverse)
        first = condition ? IfElse(std::move(*condition), std::move(number), std::move(first)) : std::move(number);
      const auto of = AreOf(rows);
      taken = of ? IfElse(*of, std::move(first), std::move(taken)) : std::move(first);
    }
    taken_by_ = st_.FreshCol("__clause");
    std::vector<Expr> all;
    for (const auto& c : rel_.columns) all.push_back(Col(c.physical));
    all.push_back(std::move(taken).Alias(taken_by_));
    // The clauses read these rows one after the other, and all of them.
    rel_ = {detail::QueryAccess::ReadWhole(rel_.query.Select(std::move(all)).Filter(Col(taken_by_).IsNotNull())),
            std::move(rel_.columns)};
  }

  ExprAst PlaceOf(const Clause& clause) const {
    ExprAst none;  // NULL
    none.pos = clause.pos;
    return CastTo(clause.action == Action::Insert ? std::move(none) : PhysicalColumn(place_, clause.pos), Type::Int64, clause.pos);
  }

  PlannerState& st_;
  const MergeAst& merge_;
  // Which kinds of rows a clause reads: pairs that match, rows of the source without a match, and rows of the table.
  bool pairs_ = false, source_alone_ = false, target_alone_ = false;
  std::vector<ColumnRef> target_, source_;
  Relation rel_{*st_.rewrite_source, {}};
  std::string place_, mark_, taken_by_;
};

}  // namespace

PreparedMerge PrepareMerge(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                           const MergeAst& merge) {
  PreparedMerge out{ResolveStoredTable(cat, snapshot, merge.catalog, merge.schema, merge.name, "MERGE INTO", merge.pos),
                    false, {}, {}};
  const Schema& schema = out.stored.table.schema();
  out.updated.resize(schema.fields.size());
  bool inserts = false;
  std::array<const Clause*, 3> last{};  // the clause that takes all rows of a kind that are left
  for (const auto& clause : merge.clauses) {
    auto& all = last[static_cast<size_t>(clause.rows)];
    if (all)
      Fail(clause.pos, "this clause is never used, because the " + std::string(Written(clause.rows)) + " in line " +
                           std::to_string(all->pos.line) + " before it has no condition and takes every row");
    if (!clause.condition) all = &clause;
    const auto check = [&](const ExprAst& expr) {
      if (ContainsAggregate(expr) || ContainsWindow(expr))
        Fail(expr.pos, "MERGE cannot use aggregate or window functions in its clauses; use a scalar subquery");
    };
    if (clause.condition) check(*clause.condition);
    for (const auto& a : clause.assignments) check(a.second);
    for (const auto& v : clause.values) check(v);

    std::vector<bool> taken(schema.fields.size());
    for (const auto& [column, value] : clause.assignments)
      out.updated[StoredColumn(schema, column, taken, "UPDATE", clause.pos)] = true;
    for (const auto& column : clause.columns) (void)StoredColumn(schema, column, taken, "INSERT", clause.pos);
    if (clause.action == Action::Insert) {
      const auto columns = clause.columns.empty() ? schema.fields.size() : clause.columns.size();
      const auto count = [](size_t n, const char* what) { return std::to_string(n) + " " + what + (n == 1 ? "" : "s"); };
      if (columns != clause.values.size())
        Fail(clause.pos, "INSERT has " + count(columns, "column") + " but " + count(clause.values.size(), "value"));
    }
    inserts |= clause.action == Action::Insert;
    out.places |= clause.rows != Rows::NotMatched && Reads(clause);
  }
  for (size_t i = 0; i < schema.fields.size(); ++i)
    if (inserts || out.updated[i]) out.columns.push_back(i);
  return out;
}

std::vector<const ExprAst*> ValuesOf(const Clause& clause, const Schema& schema) {
  std::vector<const ExprAst*> out(schema.fields.size(), nullptr);
  std::vector<bool> taken(schema.fields.size());
  for (const auto& [column, value] : clause.assignments)
    out[StoredColumn(schema, column, taken, "UPDATE", clause.pos)] = &value;
  for (size_t v = 0; v < clause.values.size(); ++v)
    out[clause.columns.empty() ? v : StoredColumn(schema, clause.columns[v], taken, "INSERT", clause.pos)] = &clause.values[v];
  return out;
}

std::optional<Query> PlanMerge(PlannerState& st, const MergeAst& merge, const PreparedMerge& prepared) {
  const Schema& schema = prepared.stored.table.schema();
  const TakenRows rows(st, merge, prepared.places);
  std::vector<Query> changes;
  for (size_t i = 0; i < merge.clauses.size(); ++i) {
    const auto& clause = merge.clauses[i];
    if (clause.action == Action::Nothing) continue;
    const auto value_of = ValuesOf(clause, schema);
    std::vector<SelectItemAst> items;
    for (const auto column : prepared.columns) {
      ExprAst value;  // NULL
      value.pos = clause.pos;
      if (value_of[column]) value = rows.Settled(clause, *value_of[column]);
      else if (clause.action == Action::Update && prepared.updated[column]) value = rows.Old(column, clause.pos);
      items.push_back({CastTo(std::move(value), schema.fields[column].type, clause.pos), ValueName(column)});
    }
    changes.push_back(rows.Changes(i, std::move(items)));
  }
  if (changes.empty()) return {};
  auto all = detail::UnionAllInOrder(changes);
  const auto only_new = std::ranges::all_of(merge.clauses, [](const Clause& c) { return c.action == Action::Insert || c.action == Action::Nothing; });
  return only_new ? all : all.Sort({{kPlace}});
}
}  // namespace quixote::sql
