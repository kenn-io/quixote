// SPDX-License-Identifier: MIT
//
// Correlated subqueries that equality joins cannot answer, and LATERAL.
//
// decorrelate.cc answers a subquery that compares its columns with outer columns by joining on
// them. A SELECT that uses an outer column in another way goes through here: in another comparison,
// in an aggregate, in its SELECT list, or together with GROUP BY or LIMIT. It is planned once for
// each distinct combination of the outer columns it reads. Those combinations are its domain:
//
//   1. The domain is SELECT DISTINCT <the columns read> FROM <the outer rows>.
//   2. The domain joins the FROM of the subquery. The planner of a SELECT adds the domain's keys to
//      each GROUP BY, DISTINCT and LIMIT, so every combination has rows and groups of its own.
//   3. The result joins back to the outer rows by equality on the domain's columns.
//
// Two rules keep a subquery's names apart from the outer ones. FindOuterReads settles every name
// once, against the subquery's planned tables. After that an outer column has no name that a later
// step could match, and outside WHERE it is an ExprKind::Outer, a constant and not a column.
//
// The rows that step 3 needs are ordinary rows of ordinary operators, so memory limits, spilling
// and cancellation work as in any other join, grouping or sort.
#include <algorithm>
#include <limits>
#include <utility>

#include "expression.h"
#include "query.h"
#include "sql/cardinality.h"
#include "sql/join_order.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {

ExprAst PhysicalColumn(const std::string& physical, Position pos) {
  ExprAst out;
  out.kind = ExprKind::Column;
  out.pos = pos;
  out.text = physical;
  out.physical = physical;
  return out;
}

ColumnRef HiddenColumn(const std::string& physical, Type type, bool nullable) {
  return {"", "", physical, detail::FoldAscii(physical), physical, type, nullable, true};
}

std::shared_ptr<TableRefAst> PlannedTable(Relation rel, Position pos) {
  auto out = std::make_shared<TableRefAst>();
  out->pos = pos;
  out->planned = std::make_shared<const Relation>(std::move(rel));
  return out;
}

// ============================================================================
// The domain, and the join back to the outer rows
// ============================================================================

// A value to stand for NULL in a join key, beside a second key that tells the two apart.
std::optional<Expr> NullPlaceholder(Type type) {
  switch (type.id()) {
    case TypeId::Boolean: return Lit(false);
    case TypeId::Utf8: return LitUtf8("");
    case TypeId::kLargeUtf8: return LitUtf8("").Cast(type);
    case TypeId::Date32: return Lit(std::chrono::sys_days{});
    case TypeId::Timestamp: return LitTicks(0, type);
    case TypeId::Int8: case TypeId::Int16: case TypeId::Int32: case TypeId::Int64:
    case TypeId::UInt8: case TypeId::UInt16: case TypeId::UInt32: case TypeId::UInt64:
    case TypeId::Float32: case TypeId::Float64: case TypeId::Decimal128:
      return Lit(int64_t{0}).Cast(type);
    default: return std::nullopt;
  }
}

// A column that only its physical name can reach.
ColumnRef Nameless(ColumnRef c) {
  c.folded_name.clear();
  c.folded_qualifier.clear();
  c.hidden = true;
  return c;
}

Domain MakeDomain(PlannerState& st, Relation& outer, const std::vector<size_t>& columns) {
  // The outer rows are read twice, for the domain and for the join back to them.
  KeepOuterRows(outer);
  const bool unchanged = SameQuery(outer.query, outer.added->before);
  outer.added->before = detail::QueryAccess::ReadWhole(outer.added->before);
  if (unchanged) outer.query = outer.added->after = outer.added->before;
  Query source = outer.added->before;
  const auto has = [&](const std::string& name) {
    return std::ranges::find(source.schema().fields, name, &Field::name) != source.schema().fields.end();
  };
  if (!std::ranges::all_of(columns, [&](size_t i) { return has(outer.columns[i].physical); })) source = outer.query;

  const auto& fields = outer.query.schema().fields;
  std::vector<bool> nullable;
  bool distinct = true;
  for (size_t i : columns) {
    const auto& c = outer.columns[i];
    const auto field = std::ranges::find(fields, c.physical, &Field::name);
    nullable.push_back(field == fields.end() || field->nullable);
    if (c.type.is_nested() || (nullable.back() && !NullPlaceholder(c.type))) distinct = false;
  }
  std::vector<ColumnRef> read;
  std::vector<KeyColumn> keys;
  std::map<std::string, std::string> names;
  std::vector<Expr> proj;
  if (!distinct) {
    // A list or struct cannot be a key. Number the outer rows and plan the subquery for each one.
    const std::string row = st.FreshCol("__row"), inner = st.FreshCol("__dc");
    outer.query = source = outer.query.Window({}, {}, {RowNumber().Alias(row)});
    outer.columns.push_back(HiddenColumn(row, Type::Int64, false));
    proj.push_back(Col(row).Alias(inner));
    read.push_back(Nameless(HiddenColumn(inner, Type::Int64, false)));
    keys.push_back({row, inner, Type::Int64, false});
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    ColumnRef c = outer.columns[columns[i]];
    const std::string inner = st.FreshCol("__dc");
    proj.push_back(Col(c.physical).Alias(inner));
    if (distinct) keys.push_back({c.physical, inner, c.type, nullable[i]});
    names.emplace(c.physical, inner);
    c.physical = inner;
    read.push_back(Nameless(std::move(c)));
  }
  Query rows = source.Select(std::move(proj));
  if (distinct) rows = rows.Distinct();
  return {{detail::QueryAccess::ReadWhole(rows), std::move(read)}, std::move(names), std::move(keys)};
}

// The key columns in a form in which two NULLs are equal.
std::vector<Expr> JoinKeys(const std::vector<KeyColumn>& keys, std::span<const std::string> physical) {
  std::vector<Expr> out;
  for (size_t i = 0; i < keys.size(); ++i) {
    if (!keys[i].nullable) {
      out.push_back(Col(physical[i]));
      continue;
    }
    out.push_back(Coalesce({Col(physical[i]), *NullPlaceholder(keys[i].type)}));
    out.push_back(Col(physical[i]).IsNull());
  }
  return out;
}

// Adds `exprs` to a query under new names.
std::vector<std::string> AddColumns(PlannerState& st, Query& query, std::vector<Expr> exprs) {
  std::vector<Expr> proj;
  for (const auto& f : query.schema().fields) proj.push_back(Col(f.name));
  std::vector<std::string> names;
  for (auto& e : exprs) {
    names.push_back(st.FreshCol("__lk"));
    proj.push_back(std::move(e).Alias(names.back()));
  }
  query = query.Select(std::move(proj));
  return names;
}

std::vector<std::string> OuterKeys(PlannerState& st, Relation& outer, const Domain& domain) {
  std::vector<std::string> physical;
  for (const auto& k : domain.keys) physical.push_back(k.outer);
  auto names = AddColumns(st, outer.query, JoinKeys(domain.keys, physical));
  for (const auto& name : names) {
    const auto& fields = outer.query.schema().fields;
    outer.columns.push_back(HiddenColumn(name, std::ranges::find(fields, name, &Field::name)->type, false));
  }
  return names;
}

// ============================================================================
// Planning a subquery for a domain
// ============================================================================

// Rows for a domain: `rel.columns` are the subquery's own output, and `keys` name the columns of
// `rel.query` that hold the domain row each belongs to.
struct Rows {
  Relation rel;
  std::vector<std::string> keys;
  bool single = false;  // at most one for each row of the domain
};

// left[0] = right[0] AND left[1] = right[1] ... on columns that are never NULL.
ExprAst KeysEqual(const std::vector<std::string>& left, const std::vector<std::string>& right, Position pos) {
  std::vector<ExprAst> terms;
  for (size_t i = 0; i < left.size(); ++i) {
    ExprAst equal;
    equal.kind = ExprKind::Binary;
    equal.pos = pos;
    equal.text = "=";
    equal.args = {PhysicalColumn(left[i], pos), PhysicalColumn(right[i], pos)};
    SetNesting(equal);
    terms.push_back(std::move(equal));
  }
  return CombineTerms("and", std::move(terms));
}

// An aggregate that reads only outer columns is one of the outer query, which SQL evaluates there.
void RefuseOuterAggregates(const ExprAst& ast, const OuterReads& reads, const Domain& domain) {
  if (!IsAggregateCall(ast)) {
    for (const auto& a : ast.args) RefuseOuterAggregates(a, reads, domain);
    return;
  }
  bool own = false;
  const ExprAst* outer = nullptr;
  ForEachColumn(ast, [&](const ExprAst& c) {
    if (domain.names.contains(c.physical)) outer = &c;
    own = own || ScopeHas(reads.own, c);  // current_date without parentheses is neither
  });
  if (outer && !own) {
    Fail(ast.pos, "an aggregate that reads only columns of the outer query, such as '" + outer->text +
                      "' here, belongs to the outer query, which is not supported", ErrorCode::NotImplemented);
  }
}

void RefuseForms(const OuterReads& reads, const Domain& domain) {
  const auto& s = reads.sel;
  auto refuse = [&](const std::string& form) {
    Fail(s.pos, form + " is not supported in this correlated subquery", ErrorCode::NotImplemented);
  };
  if (s.qualify) refuse("QUALIFY");
  if (reads.uses_window) refuse("WINDOW");
  if (!s.distinct_on.empty()) refuse("DISTINCT ON");
  if (!s.grouping_sets.empty()) refuse("GROUPING SETS, ROLLUP or CUBE");
  auto check = [&](const ExprAst& e) {
    if (ContainsWindow(e)) refuse("a window function");
    RefuseOuterAggregates(e, reads, domain);
  };
  for (const auto& it : s.items) check(it.expr);
  if (s.having) {
    check(*s.having);
    // DuckDB groups by such a column too, and then finds no group where there are no rows.
    ForEachColumn(*s.having, [&](const ExprAst& c) {
      if (s.group_by_all && domain.names.contains(c.physical)) refuse("GROUP BY ALL with an outer column in HAVING");
    });
  }
  for (const auto& o : reads.order_by) check(o.expr);
}

Rows PlanRows(PlannerState& st, const QueryAst& q, const OuterReads& reads, const Domain& domain) {
  RefuseForms(reads, domain);
  SelectAst sel = reads.sel;
  std::vector<OrderAst> order_by = reads.order_by;
  std::map<std::string, std::string> texts;  // the outer columns as they were declared
  for (const auto& c : domain.rel.columns) texts.emplace(c.physical, c.name);
  const auto rename = [&](ExprAst& c, ExprKind kind) {
    const auto found = domain.names.find(c.physical);
    if (found == domain.names.end()) return;
    c.physical = found->second;
    c.text = texts.at(c.physical);
    c.kind = kind;
  };
  const auto constant = [&](ExprAst& c) { rename(c, ExprKind::Outer); };
  // WHERE joins the domain to the tables, so there it is a table like any other.
  if (sel.where) ForEachColumn(*sel.where, [&](ExprAst& c) { rename(c, ExprKind::Column); });
  for (auto& it : sel.items) ForEachColumn(it.expr, constant);
  for (auto& g : sel.group_by) ForEachColumn(g, constant);
  if (sel.having) ForEachColumn(*sel.having, constant);
  for (auto& o : order_by) ForEachColumn(o.expr, constant);

  DomainRows rows{domain, {}, !sel.from};
  for (const auto& key : domain.keys) rows.keys.push_back(key.inner);
  auto leaf = PlannedTable(domain.rel, sel.pos);
  if (sel.from) {
    auto both = std::make_shared<TableRefAst>();
    both->kind = TableRefKind::Join;
    both->pos = sel.pos;
    both->join_type = JoinType::Cross;
    both->comma_join = true;
    both->left = std::move(leaf);
    both->right = std::move(sel.from);
    SetNesting(*both);
    sel.from = std::move(both);
  } else {
    sel.from = std::move(leaf);
  }
  Relation rel = PlanSelectForDomain(st, sel, order_by, q.limit, q.offset, rows);
  return {std::move(rel), std::move(rows.keys), rows.single};
}

QueryAst SelectQuery(SelectAst select) {
  QueryAst out;
  out.pos = select.pos;
  out.body = std::move(select);
  SetNesting(out);
  return out;
}

SelectItemAst Item(ExprAst expr, std::string alias) {
  SelectItemAst out;
  out.expr = std::move(expr);
  out.alias = std::move(alias);
  return out;
}

}  // namespace

void KeepOuterRows(Relation& rel) {
  if (!rel.added || !SameQuery(rel.query, rel.added->after)) rel.added = {rel.query, rel.query};
}

void RestoreEmptyGroups(PlannerState& st, Relation& rel, const DomainRows& rows, const GroupEnv& group) {
  Query left = rows.domain.rel.query;
  const auto left_keys = AddColumns(st, left, JoinKeys(rows.domain.keys, rows.keys));
  Query right = rel.query;
  const auto right_keys = AddColumns(st, right, JoinKeys(rows.domain.keys, rows.keys));
  std::vector<Expr> values, out;
  for (const auto& c : rel.columns) {
    const bool outer = std::ranges::find(rows.domain.rel.columns, c.physical, &ColumnRef::physical) !=
                       rows.domain.rel.columns.end();
    const auto agg = std::ranges::find(group.aggs, c.physical, &AggBinding::physical);
    const bool counts = agg != group.aggs.end() && agg->is_count;
    if (!outer) values.push_back(Col(c.physical));
    out.push_back(counts ? Coalesce({Col(c.physical), Lit(int64_t{0})}).Alias(c.physical) : Col(c.physical));
  }
  for (const auto& key : right_keys) values.push_back(Col(key));
  rel.query = left.Join(right.Select(std::move(values)), left_keys, right_keys, JoinType::Left).Select(std::move(out));
}

Query LimitForDomain(PlannerState& st, const Query& query, const std::vector<std::string>& keys,
                     std::vector<SortKey> order, std::optional<uint64_t> limit, uint64_t offset) {
  const std::string rank = st.FreshCol("__rank");
  Query ranked = query.Window(keys, std::move(order), {RowNumber().Alias(rank)});
  constexpr uint64_t kMax = std::numeric_limits<int64_t>::max();
  offset = std::min(offset, kMax);
  if (offset) ranked = ranked.Filter(Col(rank).Greater(Lit(static_cast<int64_t>(offset))));
  if (limit && *limit < kMax - offset) {
    ranked = ranked.Filter(Col(rank).LessEqual(Lit(static_cast<int64_t>(offset + *limit))));
  }
  return ranked;
}

Unnested UnnestSubquery(PlannerState& st, Relation& outer, const QueryAst& sub, const OuterReads& reads) {
  const Domain domain = MakeDomain(st, outer, reads.columns);
  Rows rows = PlanRows(st, sub, reads, domain);
  Unnested out;
  out.single_row = rows.single;
  out.outer_keys = OuterKeys(st, outer, domain);
  out.inner_keys = AddColumns(st, rows.rel.query, JoinKeys(domain.keys, rows.keys));
  std::vector<ColumnRef> inner;
  std::vector<Expr> proj;
  SelectAst s;
  s.pos = sub.pos;
  for (auto& c : rows.rel.columns) {
    // The names of the subquery's output can be those of the outer rows.
    const std::string physical = st.FreshCol("__do");
    proj.push_back(Col(c.physical).Alias(physical));
    c.physical = physical;
    ExprAst item = PhysicalColumn(physical, sub.pos);
    // A bare NULL takes the type of what it is compared with.
    if (c.untyped_null && !st.inferred_params) item.kind = ExprKind::Null;
    s.items.push_back(Item(std::move(item), c.name));
    inner.push_back(std::move(c));
  }
  for (size_t i = 0; i < out.inner_keys.size(); ++i) {
    proj.push_back(Col(out.inner_keys[i]));
    const auto& outer_key = outer.columns[outer.columns.size() - out.inner_keys.size() + i];
    inner.push_back(HiddenColumn(out.inner_keys[i], outer_key.type, false));
  }
  s.where = KeysEqual(out.inner_keys, out.outer_keys, sub.pos);
  s.from = PlannedTable({rows.rel.query.Select(std::move(proj)), std::move(inner)}, sub.pos);
  out.rows = s.from->planned;
  out.query = SelectQuery(std::move(s));
  return out;
}

ExprAst JoinSingleRow(PlannerState& st, Relation& outer, const Unnested& sub, Position pos) {
  const auto& select = std::get<SelectAst>(sub.query.body);
  if (select.items.size() != 1) {
    Fail(pos, "scalar subquery must return exactly 1 column, got " + std::to_string(select.items.size()));
  }
  ColumnRef value = sub.rows->columns[0];
  const Query& rows = sub.rows->query;
  const bool flip = !st.inferred_params && EstimateCardinality(outer.query) < EstimateCardinality(rows);
  outer.query = flip ? rows.Join(outer.query, sub.inner_keys, sub.outer_keys, JoinType::Right)
                     : outer.query.Join(rows, sub.outer_keys, sub.inner_keys, JoinType::Left);
  value.name = value.physical;
  value.folded_name = detail::FoldAscii(value.physical);
  value.nullable = value.hidden = true;
  const std::string physical = value.physical;
  outer.columns.push_back(std::move(value));
  std::vector<Expr> proj;
  for (const auto& c : outer.columns) proj.push_back(Col(c.physical));
  outer.query = outer.query.Select(std::move(proj));
  return PhysicalColumn(physical, pos);
}

// ============================================================================
// LATERAL
// ============================================================================

namespace {

const TableRefAst& FirstTable(const TableRefAst& ref) {
  const auto* first = &ref;
  while (first->kind == TableRefKind::Join) first = first->left.get();
  return *first;
}

// `ref` with its first table replaced.
std::shared_ptr<TableRefAst> WithFirstTable(const TableRefAst& ref, std::shared_ptr<TableRefAst> table) {
  if (ref.kind != TableRefKind::Join) return table;
  auto out = std::make_shared<TableRefAst>(ref);
  out->left = WithFirstTable(*ref.left, std::move(table));
  SetNesting(*out);
  return out;
}

// The column that `ast` names in `cols`, or the struct column it reads a field of. Null if there is
// none or more than one.
const ColumnRef* NamedColumn(const std::vector<ColumnRef>& cols, const ExprAst& ast) {
  if (!ast.physical.empty()) {
    const auto found = std::ranges::find(cols, ast.physical, &ColumnRef::physical);
    return found == cols.end() ? nullptr : &*found;
  }
  if (const auto* c = ResolveColumn(cols, ast.qualifier, ast.text, ast.pos, true)) return c;
  if (ast.qualifier.empty()) return nullptr;
  const auto* c = ResolveColumn(cols, "", ast.qualifier, ast.pos, true);
  return c && c->type.id() == TypeId::kStruct ? c : nullptr;
}

// The conditions of `where` that a relation with the columns `cols` can evaluate on its own. A name
// that is not among them can be an alias here and a column of another table later, so a condition
// that does not bind is only one to leave for later.
std::vector<ExprAst> ConditionsOn(PlannerState& st, const std::vector<ColumnRef>& cols, const WhereConjuncts& where) {
  std::vector<ExprAst> out;
  if (st.inferred_params) return out;  // binding records the types of parameters
  // In a chain of LATERAL, `where` comes back here once for each join, on top of the functions that plan them. If
  // that is too deep, the call above this one goes on without conditions.
  detail::CheckStack();
  try {
    for (auto& p : where(cols)) {
      bool some = false, all = !ContainsSubquery(p);
      ForEachColumn(p, [&](const ExprAst& c) {
        some = true;
        all = all && NamedColumn(cols, c);
      });
      if (!some || !all) continue;
      (void)CoerceTo(st, BindExpr(st, p, cols, nullptr, nullptr, Type::Boolean), Type::Boolean, p.pos);
      out.push_back(std::move(p));
    }
  } catch (const EngineError&) {
  }
  return out;
}

// The rows of a LATERAL subquery under the names of its alias, with the keys that join them to the
// rows they were planned for. `left` gets the same keys. The keys are columns without a name. Null
// if the subquery does not read `left`.
struct KeyedTable {
  Relation rel;
  std::vector<std::string> outer_keys, keys;
};
std::optional<KeyedTable> PlanKeyedTable(PlannerState& st, const TableRefAst& ref, Relation& left, OuterScope& scope) {
  const auto& sub = *ref.subquery;
  if (!std::holds_alternative<SelectAst>(sub.body)) return std::nullopt;
  auto& from = st.FactsOf(ref.subquery).from;
  const auto find_reads = [&] { return FindOuterReads(st, sub, *from, left.columns); };
  if (from && find_reads().columns.empty()) return std::nullopt;  // before its WITH is planned for nothing
  const CteScope ctes = scope.PlanCtes(sub);
  if (!from) {
    auto planned = scope.PlanFrom(sub);
    from = std::move(planned.columns);
  }
  const auto reads = find_reads();
  if (reads.columns.empty()) return std::nullopt;
  const Domain domain = MakeDomain(st, left, reads.columns);
  Rows rows = PlanRows(st, sub, reads, domain);
  auto outer_keys = OuterKeys(st, left, domain);
  auto keys = AddColumns(st, rows.rel.query, JoinKeys(domain.keys, rows.keys));
  const auto& aliases = ref.column_aliases;
  if (aliases.size() > rows.rel.columns.size()) Fail(ref.pos, TooManyNames(aliases.size(), rows.rel.columns.size()));
  std::vector<Expr> proj;
  std::vector<ColumnRef> columns;
  for (size_t i = 0; i < rows.rel.columns.size(); ++i) {
    ColumnRef c = rows.rel.columns[i];
    const std::string physical = st.FreshCol("__c");
    proj.push_back(Col(c.physical).Alias(physical));
    c.physical = physical;
    c.qualifier = ref.alias;
    c.folded_qualifier = detail::FoldAscii(c.qualifier);
    if (i < aliases.size()) c.name = aliases[i];
    c.written_name.clear();  // these are the names of a table now
    c.folded_name = detail::FoldAscii(c.name);
    columns.push_back(std::move(c));
  }
  for (size_t i = 0; i < keys.size(); ++i) {
    proj.push_back(Col(keys[i]));
    const auto& outer_key = left.columns[left.columns.size() - keys.size() + i];
    columns.push_back(Nameless(HiddenColumn(keys[i], outer_key.type, false)));
  }
  return KeyedTable{{rows.rel.query.Select(std::move(proj)), std::move(columns)}, std::move(outer_keys), std::move(keys)};
}

// Joins the rows of `left` to `right`, which holds the rows of a LATERAL subquery planned for them.
Relation JoinKeyedTable(PlannerState& st, const TableRefAst& join, const Relation& left, Relation right,
                        const KeyedTable& table, std::vector<ExprAst>& above) {
  const bool outer = join.join_type == JoinType::Left;
  std::vector<ColumnRef> columns = left.columns;
  for (auto& c : right.columns) {
    if (std::ranges::find(table.keys, c.physical) != table.keys.end()) continue;
    c.nullable = c.nullable || outer;
    columns.push_back(std::move(c));
  }
  std::vector<Expr> conditions;
  if (join.on) {
    for (auto& p : Conjuncts(*join.on)) {
      if (!outer) {
        above.push_back(std::move(p));
        continue;
      }
      auto bound = CoerceTo(st, BindExpr(st, p, columns, nullptr, nullptr, Type::Boolean), Type::Boolean, p.pos);
      conditions.push_back(std::move(bound.expr));
    }
  }
  std::optional<Expr> condition;
  if (!conditions.empty()) condition = FoldBalanced(std::move(conditions), &Expr::And);
  const auto type = outer ? JoinType::Left : JoinType::Inner;
  const bool flip = !st.inferred_params && (!condition || IsNonThrowingBound(columns, *condition)) &&
                    EstimateCardinality(left.query) < EstimateCardinality(right.query);
  const Query joined = flip ? right.query.Join(left.query, table.keys, table.outer_keys, FlipJoinType(type), condition)
                            : left.query.Join(right.query, table.outer_keys, table.keys, type, condition);
  std::vector<Expr> clean;
  for (const auto& c : columns) clean.push_back(Col(c.physical));
  return {joined.Select(std::move(clean)), std::move(columns)};
}

}  // namespace

bool HasLateral(const TableRefAst& ref) {
  return ref.lateral || (ref.kind == TableRefKind::Join && (HasLateral(*ref.left) || HasLateral(*ref.right)));
}

bool IsLateralJoin(const TableRefAst& ref) {
  return ref.kind == TableRefKind::Join && FirstTable(*ref.right).lateral;
}

Relation PlanLateralJoin(PlannerState& st, const TableRefAst& join, const WhereConjuncts& where) {
  detail::CheckStack(join.nesting);
  const auto type = join.join_type;
  if (type != JoinType::Inner && type != JoinType::Cross && type != JoinType::Left) {
    Fail(join.pos, "a LATERAL join must be INNER or LEFT");
  }
  if (!join.using_cols.empty() || join.natural) {
    Fail(join.pos, "a LATERAL join with USING or NATURAL is not supported", ErrorCode::NotImplemented);
  }
  // The joins behind the subquery see its rows for one row of `left` at a time. One that keeps the
  // rows of its other side would keep them once for each row of `left`.
  for (const auto* ref = join.right.get(); ref->kind == TableRefKind::Join; ref = ref->left.get()) {
    const auto kind = ref->join_type;
    if (kind == JoinType::Right || kind == JoinType::Full || kind == JoinType::RightSemi || kind == JoinType::RightAnti) {
      Fail(ref->pos, "a RIGHT or FULL JOIN behind a comma and LATERAL is not supported", ErrorCode::NotImplemented);
    }
  }
  const auto& lateral = FirstTable(*join.right);
  // A condition on `left` alone removes rows before the subquery is planned for them. Whether it
  // is one is certain only once the names of both sides are known. If it was not, plan again.
  bool& may_push = st.FactsOf(lateral.subquery).push_conditions;
  for (;;) {
    const bool push = may_push;
    std::vector<ExprAst> below;
    Relation left = !push ? PlanFromClause(st, join.left.get())
                          : PlanFromWhere(st, *join.left, [&](const std::vector<ColumnRef>& cols) {
      return below = ConditionsOn(st, cols, where);
    });
    const auto left_names = left.columns;
    std::vector<ExprAst> above;
    std::optional<KeyedTable> table;
    std::shared_ptr<TableRefAst> right;
    {
      OuterScope scope(st, left_names, *lateral.subquery, true);
      table = PlanKeyedTable(st, lateral, left, scope);
      TableRefAst derived = lateral;
      derived.lateral = false;
      right = WithFirstTable(*join.right, PlannedTable(table ? table->rel : PlanFromClause(st, &derived), lateral.pos));
    }
    Relation out = [&] {
      if (table) return JoinKeyedTable(st, join, left, PlanFromClause(st, right.get()), *table, above);
      TableRefAst plain = join;
      plain.left = PlannedTable(std::move(left), join.pos);
      plain.right = std::move(right);
      return PlanFromClause(st, &plain);
    }();
    for (auto& p : where(out.columns)) {
      const auto pushed = std::ranges::find_if(below, [&](const ExprAst& q) { return AstStructurallyEqual(p, q); });
      bool same = pushed != below.end();
      ForEachColumn(p, [&](const ExprAst& c) {
        const auto *a = NamedColumn(left_names, c), *b = NamedColumn(out.columns, c);
        same = same && a && b && a->physical == b->physical;
      });
      if (same) below.erase(pushed);
      else above.push_back(std::move(p));
    }
    if (below.empty()) {
      ApplyConjuncts(st, out, std::move(above));
      return out;
    }
    may_push = false;
  }
}

OuterScope::OuterScope(PlannerState& st, const std::vector<ColumnRef>& columns, const QueryAst& sub, bool lateral)
    : OuterScope(st, columns, std::holds_alternative<SetOpAst>(sub.body)    ? "in a set operation"
                              : std::holds_alternative<ValuesAst>(sub.body) ? "in VALUES"
                                                                            : "",
                 false) {
  if (!lateral) st.outer_scopes.back().select = st.select;
  if (sub.on_scope) {
    // Under an outer join, WHERE would also remove the rows that the outer join keeps.
    st.outer_scopes.insert(st.outer_scopes.end() - 1,
                           {&sub.on_scope->before, "in ON from a table before its join; move the condition to the ON of "
                                                   "the join with that table, or to WHERE if no outer join is around it"});
    ++scopes_;
  }
  if (const auto* sel = std::get_if<SelectAst>(&sub.body)) select_.emplace(st, *sel);
}

CteScope OuterScope::PlanCtes(const QueryAst& sub) {
  struct Reader {
    PlannerState& st;
    std::string_view before = std::exchange(st.outer_scopes.back().reader, "in a common table expression");
    ~Reader() { st.outer_scopes.back().reader = before; }
  } reader{st_};
  return CteScope(st_, sub.ctes);
}

Relation OuterScope::PlanFrom(const QueryAst& sub) {
  st_.outer_scopes.back().reader = "in FROM";
  Relation from = PlanFromClause(st_, std::get<SelectAst>(sub.body).from.get());
  st_.outer_scopes.back().reader = "";
  return from;
}

}  // namespace quixote::sql
