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
// A derived table in its FROM that reads outer columns has a domain of its own. Its rows for that
// domain are a table with keys, which WHERE compares with columns added to the outer rows. After that
// the subquery is one that compares its columns with outer ones, and goes the usual way. Both sides of
// a set operation get one domain, and its keys are columns of the set operation too.
//
// A subquery inside it can read the outer query as well. Those columns are part of the domain too, and
// the subquery finds them there by their physical names. Only a second attempt looks for them; see
// PlannerState::FailedReads.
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
// `ref` with its first table replaced.
std::shared_ptr<TableRefAst> WithFirstTable(const TableRefAst& ref, std::shared_ptr<TableRefAst> table) {
  if (ref.kind != TableRefKind::Join) return table;
  auto out = std::make_shared<TableRefAst>(ref);
  out->left = WithFirstTable(*ref.left, std::move(table));
  SetNesting(*out);
  return out;
}

namespace {

ColumnRef HiddenColumn(const std::string& physical, Type type, bool nullable) {
  return {"", "", physical, detail::FoldAscii(physical), physical, type, nullable, true};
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
    case TypeId::Timestamp: case TypeId::kDuration: return LitTicks(0, type);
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
    auto equal = Node(ExprKind::Binary, pos, "=");
    equal.args = {PhysicalColumn(left[i], pos), PhysicalColumn(right[i], pos)};
    SetNesting(equal);
    terms.push_back(std::move(equal));
  }
  return CombineTerms("and", std::move(terms));
}

void RefuseForms(PlannerState& st, const OuterReads& reads, const Domain& domain) {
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
    RefuseOuterAggregates(st, e, reads.own);
  };
  for (const auto& it : s.items) check(it.expr);
  if (s.where) RefuseOuterAggregates(st, *s.where, reads.own);
  if (s.having) {
    check(*s.having);
    // DuckDB groups by such a column too, and then finds no group where there are no rows.
    ForEachColumn(*s.having, [&](const ExprAst& c) {
      if (s.group_by_all && domain.names.contains(c.physical)) refuse("GROUP BY ALL with an outer column in HAVING");
    });
  }
  for (const auto& o : reads.order_by) check(o.expr);
}

Rows PlanRows(PlannerState& st, const QueryAst& q, const OuterReads& reads, const Domain& domain, bool ordered = false) {
  RefuseForms(st, reads, domain);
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
  if (reads.further_in) {
    ForEachClause(sel, order_by, [&](ExprAst& e) {
      (void)MapColumnsFurtherIn(e, [&](const ExprAst& c) -> std::optional<ExprAst> {
        if (!domain.names.contains(c.physical)) return std::nullopt;
        ExprAst out = c;
        out.physical = domain.names.at(c.physical);
        return out;
      });
    });
  }

  DomainRows rows{domain, {}, !sel.from, ordered};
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

std::vector<std::pair<ExprAst, ExprAst>> KeysWithNulls(const ExprAst& a, const ColumnRef* column_a, const ExprAst& b, const ColumnRef* column_b) {
  if (!column_a || !column_b || column_a->untyped_null || column_b->untyped_null) return {};
  const Type &type_a = column_a->type, &type_b = column_b->type;
  // The value that stands for NULL has to be the same one after a conversion to the type of both.
  const auto number = [](const Type& type) { return type.integer_bits() || type.is_floating() || type.id() == TypeId::Decimal128; };
  if (!(type_a == type_b || (number(type_a) && number(type_b))) || !DecimalCommonFits(type_a, type_b) || !NullPlaceholder(type_a)) return {};
  if (!column_a->nullable || !column_b->nullable) return {{a, b}};
  const auto value = [](const ExprAst& column) {
    auto out = Node(ExprKind::Call, column.pos, std::string(kNullAsValue));
    out.extra = "key";  // The parser makes no call with this.
    out.args = {column};
    SetNesting(out);
    return out;
  };
  const auto is_null = [](const ExprAst& column) {
    auto out = Node(ExprKind::IsNull, column.pos);
    out.args = {column};
    SetNesting(out);
    return out;
  };
  return {{value(a), value(b)}, {is_null(a), is_null(b)}};
}

std::vector<std::pair<ExprAst, ExprAst>> TakeKeysWithNulls(std::vector<ExprAst>& conditions, const FindColumn& left, const FindColumn& right) {
  std::vector<std::pair<ExprAst, ExprAst>> keys;
  std::erase_if(conditions, [&](const ExprAst& c) {
    if (c.kind != ExprKind::Binary || c.text != "is_not_distinct_from") return false;
    auto own = KeysWithNulls(c.args[0], left(c.args[0]), c.args[1], right(c.args[1]));
    if (own.empty()) own = KeysWithNulls(c.args[1], left(c.args[1]), c.args[0], right(c.args[0]));
    std::ranges::move(own, std::back_inserter(keys));
    return !own.empty();
  });
  return keys;
}

BoundVal NullAsValue(BoundVal column) {
  const auto type = column.type;
  return {Coalesce({std::move(column.expr), *NullPlaceholder(type)}), type, false, nullptr};
}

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

std::optional<Query> FirstForDomain(PlannerState& st, const Query& query, const std::vector<std::string>& keys,
                                    const std::vector<std::string>& columns, const std::vector<SortKey>& order) {
  std::vector<Expr> groups, out, first;
  for (const auto& key : keys) {
    groups.push_back(Col(key));
    out.push_back(Col(key));
  }
  try {
    // First() takes the row that is first in the input if several are first in the order. So all columns have the same one.
    // As one value, a row is compared once and not for each column, but it is put together for each pair. That was slower
    // for two columns and one sort key, and up to four times faster for more.
    if (order.empty() || columns.size() + order.size() <= 3) {
      for (const auto& column : columns) {
        // Without an order any row will do. Only here, as First() asks for one.
        first.push_back((order.empty() ? detail::ExprAccess::OrderedAggregate(detail::Op::FirstKept, Col(column), {}, "first") : Col(column).First(order)).Alias(column));
        out.push_back(Col(column));
      }
    } else {
      const std::string row = st.FreshCol("__first");
      std::vector<std::pair<std::string, Expr>> fields;
      for (const auto& column : columns) {
        const auto field = std::to_string(fields.size());  // a column can have no name, and a field needs one
        fields.emplace_back(field, Col(column));
        out.push_back(Col(row).StructField(field).Alias(column));
      }
      first.push_back(StructPack(std::move(fields)).First(order).Alias(row));
    }
    auto found = query.GroupBy(std::move(groups), std::move(first)).Select(std::move(out));
    (void)found.schema();
    return found;
  } catch (const EngineError&) {  // A window takes more: an order by a list or by many keys, or a value of the deepest type.
    return {};
  }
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
    if (c.plain_null && !st.inferred_params) item.kind = ExprKind::Null;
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
// Derived tables and set operations that read the outer rows
// ============================================================================

namespace {

std::shared_ptr<TableRefAst> CrossJoin(detail::TreePtr<TableRefAst> left, detail::TreePtr<TableRefAst> right) {
  auto out = std::make_shared<TableRefAst>();
  out->kind = TableRefKind::Join;
  out->pos = right->pos;
  out->join_type = JoinType::Cross;
  out->left = std::move(left);
  out->right = std::move(right);
  SetNesting(*out);
  return out;
}

// unnest(list) in FROM as a derived table, (SELECT names FROM (SELECT list AS l) s, unnest(s.l) AS u). As one, it can read
// the outer query. The list cannot read the tables to its left there.
std::shared_ptr<TableRefAst> UnnestAsTable(const TableRefAst& unnest) {
  const std::string function = UnnestName(unnest), name = unnest.alias.empty() ? function : unnest.alias;
  const std::string list = detail::FoldAscii(name) == "__list" ? "__list_" : "__list";
  const auto column = [&](const std::string& qualifier, const std::string& text) {
    auto out = Node(ExprKind::Column, unnest.pos);
    out.qualifier = qualifier;
    out.text = text;
    return out;
  };
  const auto derived = [&](SelectAst sel, const std::string& alias) {
    sel.pos = unnest.pos;
    auto out = std::make_shared<TableRefAst>();
    out->kind = TableRefKind::Subquery;
    out->pos = unnest.pos;
    out->alias = alias;
    out->subquery = std::make_shared<QueryAst>(SelectQuery(std::move(sel)));
    SetNesting(*out);
    return out;
  };
  SelectAst one, all;
  for (const auto& arg : unnest.func_args) one.items.push_back({arg, list, {}, {}});
  auto taken = std::make_shared<TableRefAst>(unnest);
  taken->func_args.assign(unnest.func_args.size(), column(list, list));
  taken->lateral = true;
  std::vector<std::string> names = unnest.column_aliases;
  if (names.empty()) names.push_back(name);
  if (unnest.with_ordinality && names.size() < 2) names.push_back("ordinality");
  // The name of the function is a second name for the elements then, see PlanUnnest.
  if (unnest.column_aliases.empty() && detail::FoldAscii(name) != function) names.push_back(function);
  for (const auto& n : names) all.items.push_back({column(name, n), n, {}, {}});
  all.from = CrossJoin(derived(std::move(one), list), std::move(taken));
  return derived(std::move(all), name);
}

// Calls `f` for the derived tables of a FROM, and for each unnest(), until it returns true. One with LATERAL is planned
// with the tables to its left.
template <class F>
bool AnyDerivedTable(const TableRefAst& ref, const F& f) {
  detail::CheckStack(ref.nesting);
  if (ref.kind == TableRefKind::Join) return AnyDerivedTable(*ref.left, f) || AnyDerivedTable(*ref.right, f);
  return (IsUnnest(ref) || (ref.kind == TableRefKind::Subquery && !ref.lateral && !ref.planned)) && f(ref);
}

size_t PlaceOf(const std::vector<ColumnRef>& columns, const std::string& physical) {
  return std::ranges::find(columns, physical, &ColumnRef::physical) - columns.begin();
}

bool HasColumn(const std::vector<ColumnRef>& columns, const ExprAst& c) {
  return c.physical.empty() ? ScopeHas(columns, c) : PlaceOf(columns, c.physical) < columns.size();
}

// Whether the list of an unnest() names a column that `outer` has too.
bool ListNames(const TableRefAst& unnest, const std::vector<ColumnRef>& outer) {
  bool found = false;
  for (const auto& arg : unnest.func_args) ForEachColumn(arg, [&](const ExprAst& c) { found = found || HasColumn(outer, c); });
  return found;
}

// Whether a query names a column that `outer` has too. A quick look at the names, which can still mean something else.
bool NamesOuter(const PlannerState& st, const QueryAst& query, const std::vector<ColumnRef>& outer) {
  detail::CheckStack(query.nesting);
  if (const auto* op = std::get_if<SetOpAst>(&query.body)) return NamesOuter(st, *op->left, outer) || NamesOuter(st, *op->right, outer);
  const auto* sel = std::get_if<SelectAst>(&query.body);
  if (!sel) return false;
  bool found = false;
  const auto look = [&](const ExprAst& e) {
    if (found) return;
    ForEachColumn(e, [&](const ExprAst& c) { found = found || HasColumn(outer, c); });
  };
  const auto look_all = [&](const std::vector<ExprAst>& list) { for (const auto& e : list) look(e); };
  for (const auto& it : sel->items) look(it.expr);
  if (sel->where) look(*sel->where);
  look_all(sel->group_by);
  for (const auto& set : sel->grouping_sets) look_all(set);
  if (sel->having) look(*sel->having);
  if (sel->qualify) look(*sel->qualify);
  look_all(sel->distinct_on);
  for (const auto& w : sel->windows) {
    look_all(w.spec.partition_by);
    for (const auto& o : w.spec.order_by) look(o.expr);
  }
  for (const auto& o : query.order_by) look(o.expr);
  if (!found && (!st.reads.further_in.empty() || !st.reads.aggregates.empty())) {
    ForEachClause(*sel, query.order_by, [&](ExprAst e) {
      (void)MapColumnsFurtherIn(e, [&](const ExprAst& c) -> std::optional<ExprAst> {
        found = found || HasColumn(outer, c);
        return std::nullopt;
      });
    });
  }
  return found || (sel->from && AnyDerivedTable(*sel->from, [&](const TableRefAst& t) {
    return IsUnnest(t) ? ListNames(t, outer) : NamesOuter(st, *t.subquery, outer);
  }));
}

// Whether a derived table or an arm of a set operation reads the outer query: planned on its own, it fails because of
// that. Its names alone do not tell. DuckDB takes some for an alias in the same query, and that is what planning does.
bool PartReadsOuter(PlannerState& st, const std::shared_ptr<QueryAst>& part, const std::vector<ColumnRef>& outer) {
  if (st.reads.further_in.contains(part->pos.offset)) return true;
  if (!NamesOuter(st, *part, outer)) return false;
  auto& known = st.FactsOf(part).reads_outer;
  if (known) return *known;
  const OuterScope scope(st, outer, "in FROM", false);
  PlanAttempt attempt(st);
  try {
    (void)PlanQuery(st, *part);
    known = false;
  } catch (const EngineError&) {
    known = attempt.ReadOuter();  // any other error comes again
  }
  attempt.Undo();
  st.statement.active.CheckHost();
  return *known;
}

// The domains of the parts of one subquery. Parts that read the same outer columns share one.
class Domains {
 public:
  using Shared = std::shared_ptr<const Domain>;
  Shared Of(PlannerState& st, Relation& outer, const std::vector<size_t>& columns) {
    std::vector<std::string> read;
    for (const size_t i : columns) read.push_back(outer.columns[i].physical);
    for (const auto& known : known_)
      if (known.read == read) return known.domain;
    known_.push_back({std::move(read), std::make_shared<const Domain>(MakeDomain(st, outer, columns)), {}});
    return known_.back().domain;
  }
  // The columns with its keys, which this adds to the outer rows once.
  const std::vector<std::string>& OuterKeys(PlannerState& st, Relation& outer, const Shared& domain) {
    auto& known = *std::ranges::find(known_, domain, &Known::domain);
    if (known.outer_keys.empty()) known.outer_keys = sql::OuterKeys(st, outer, *domain);
    return known.outer_keys;
  }

 private:
  struct Known {
    std::vector<std::string> read;
    Shared domain;
    std::vector<std::string> outer_keys;
  };
  std::vector<Known> known_;
};

struct RowsOfDomain {
  Rows rows;
  Domains::Shared domain;
};

// The columns of `rel` and the keys of `domain`, from a join of the two.
Rows WithDomain(const Domain& domain, const Query& joined, Relation rel) {
  std::vector<Expr> proj;
  std::vector<std::string> keys;
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  for (const auto& key : domain.keys) {
    proj.push_back(Col(key.inner));
    keys.push_back(key.inner);
  }
  return {{joined.Select(std::move(proj)), std::move(rel.columns)}, std::move(keys)};
}

RowsOfDomain PlanRowsFor(PlannerState& st, const std::shared_ptr<QueryAst>& query, Relation& outer, Domains& domains, bool ordered);

// Plans a query without outer values, which fails, and so says which part of it reads the outer query where none can. Its
// common table expressions are in scope.
[[noreturn]] void FailToRead(PlannerState& st, QueryAst query) {
  query.ctes.clear();
  (void)PlanQuery(st, query);
  Fail(query.pos, "a subquery cannot read the outer query here", ErrorCode::NotImplemented);
}

// Both sides have their rows for each row of one domain, which is a further part of what they are compared by.
RowsOfDomain PlanSetOpFor(PlannerState& st, const QueryAst& query, const SetOpAst& op, Relation& outer, Domains& domains, bool ordered) {
  std::optional<RowsOfDomain> left, right;
  if (PartReadsOuter(st, op.left, outer.columns)) left = PlanRowsFor(st, op.left, outer, domains, false);
  if (PartReadsOuter(st, op.right, outer.columns)) right = PlanRowsFor(st, op.right, outer, domains, false);
  if (!left && !right) FailToRead(st, query);
  auto domain = left ? left->domain : right->domain;
  if (left && right && left->domain != right->domain) {
    std::vector<size_t> columns;
    for (const auto& side : {left->domain, right->domain})
      for (const auto& key : domains.OuterKeys(st, outer, side)) columns.push_back(PlaceOf(outer.columns, key));
    std::ranges::sort(columns);
    domain = domains.Of(st, outer, columns);
    for (auto* side : {&*left, &*right}) {
      std::vector<std::string> own;
      for (const auto& key : domains.OuterKeys(st, outer, side->domain)) own.push_back(domain->names.at(key));
      auto& rel = side->rows.rel;
      const auto keys = AddColumns(st, rel.query, JoinKeys(side->domain->keys, side->rows.keys));
      const Query joined = domain->rel.query.Join(rel.query, own, keys, JoinType::Inner);
      side->rows = WithDomain(*domain, joined, std::move(rel));
    }
  }
  const auto rows_of = [&](std::optional<RowsOfDomain>& side, const QueryAst& ast) {
    if (side) return std::move(side->rows);
    const OuterScope scope(st, outer.columns, ast, true);
    Relation rel = PlanQuery(st, ast);
    const Query joined = domain->rel.query.Join(rel.query, {}, {}, JoinType::Cross);
    return WithDomain(*domain, joined, std::move(rel));
  };
  Rows sides[] = {rows_of(left, *op.left), rows_of(right, *op.right)};
  std::vector<std::string> keys;
  for (const auto& key : domain->keys) keys.push_back(st.FreshCol("__sk"));
  for (auto& side : sides)
    for (size_t i = 0; i < keys.size(); ++i) {
      auto key = HiddenColumn(keys[i], domain->keys[i].type, domain->keys[i].nullable);
      key.physical = side.keys[i];
      side.rel.columns.push_back(std::move(key));
    }
  auto rel = CombineSetOp(st, op, std::move(sides[0].rel), std::move(sides[1].rel), query.order_by, query.limit, query.offset,
                          keys, ordered);
  return {{std::move(rel), std::move(keys)}, std::move(domain)};
}

// The rows of a query that reads the outer one, for the distinct values that it reads. If they are `ordered`, those for
// one row of the domain come in the order of its ORDER BY.
RowsOfDomain PlanRowsFor(PlannerState& st, const std::shared_ptr<QueryAst>& written, Relation& outer, Domains& domains, bool ordered) {
  const auto query = SettleReadsFurtherIn(st, written, outer.columns, true);
  OuterScope scope(st, outer.columns, *query, true);
  const CteScope ctes = scope.PlanCtes(*query);
  if (const auto* op = std::get_if<SetOpAst>(&query->body)) return PlanSetOpFor(st, *query, *op, outer, domains, ordered);
  auto& facts = st.FactsOf(query);
  auto& from = facts.from;
  if (!from && facts.parts_read_outer != true)
    if (auto planned = scope.PlanFromAlone(query)) from = std::move(planned->columns);
  std::optional<QueryAst> with_parts;
  if (facts.parts_read_outer == true) with_parts = PlanPartsForOuter(st, outer, *query);
  const auto& select = with_parts ? *with_parts : *query;
  if (!from) from = scope.PlanFrom(select).columns;
  const auto reads = FindOuterReads(st, select, *from, outer.columns);
  if (reads.columns.empty()) FailToRead(st, select);
  const auto domain = domains.Of(st, outer, reads.columns);
  return {PlanRows(st, select, reads, *domain, ordered), domain};
}

// The rows of a derived table under the names of its alias, with the keys that join them to the rows
// they were planned for. `left` gets the same keys. The keys are columns without a name.
struct KeyedTable {
  Relation rel;
  std::vector<std::string> outer_keys, keys;
  Domains::Shared domain;
};
KeyedTable PlanKeyedTable(PlannerState& st, const TableRefAst& ref, Relation& left, Domains& domains, bool ordered) {
  auto [rows, domain] = PlanRowsFor(st, ref.subquery, left, domains, ordered);
  const auto outer_keys = domains.OuterKeys(st, left, domain);
  auto keys = AddColumns(st, rows.rel.query, JoinKeys(domain->keys, rows.keys));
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
    // Clauses after a parenthesized query still see the names it wrote.
    if (ref.parenthesized && !c.written_name.empty()) c.name = c.written_name;
    if (i < aliases.size()) c.name = aliases[i];
    c.written_name.clear();  // these are the names of a table now
    c.folded_name = detail::FoldAscii(c.name);
    columns.push_back(std::move(c));
  }
  for (size_t i = 0; i < keys.size(); ++i) {
    proj.push_back(Col(keys[i]));
    columns.push_back(Nameless(HiddenColumn(keys[i], left.columns[PlaceOf(left.columns, outer_keys[i])].type, false)));
  }
  return {{rows.rel.query.Select(std::move(proj)), std::move(columns)}, outer_keys, std::move(keys), std::move(domain)};
}

// Tables of a FROM, and the domains that some of them have their rows for, with the columns of the keys. Nothing compares
// these with anything yet.
struct KeyedTables {
  detail::TreePtr<TableRefAst> ref;
  std::vector<std::pair<Domains::Shared, std::vector<std::string>>> keys;
};

const TableRefAst& FirstTable(const TableRefAst& ref) {
  const auto* first = &ref;
  while (first->kind == TableRefKind::Join) first = first->left.get();
  return *first;
}

// Whether the list of an unnest() reads the outer query. The tables to its left have the columns `before`, which hide others.
bool ListReadsOuter(const TableRefAst& unnest, const std::vector<ColumnRef>& before, const std::vector<ColumnRef>& outer) {
  bool reads = false, beside = false;
  for (const auto& arg : unnest.func_args)
    ForEachColumn(arg, [&](const ExprAst& c) {
      if (HasColumn(before, c)) beside = true;
      else reads = reads || HasColumn(outer, c);
    });
  if (reads && beside) {
    Fail(unnest.pos, "a list in FROM cannot read the outer query and a table to its left at once; put what it reads of the outer "
                     "query into a table before it, as in FROM (SELECT t.a AS a) s, unnest(s.a || x)", ErrorCode::NotImplemented);
  }
  return reads;
}

// `ref` with each derived table that reads the outer rows planned for them. `before` has the tables to its left, if any.
KeyedTables PlanDerivedTables(PlannerState& st, const detail::TreePtr<TableRefAst>& ref, Relation& outer, Domains& domains,
                              const detail::TreePtr<TableRefAst>& before = {}) {
  const auto reads = [&](const TableRefAst& table) {
    return IsUnnest(table) ? ListNames(table, outer.columns) : PartReadsOuter(st, table.subquery, outer.columns);
  };
  if (!AnyDerivedTable(*ref, reads)) return {ref, {}};
  if (IsUnnest(*ref)) {
    const auto hidden = before ? PlanFromClause(st, before.get()).columns : std::vector<ColumnRef>();
    if (!ListReadsOuter(*ref, hidden, outer.columns)) return {ref, {}};
    auto table = PlanKeyedTable(st, *UnnestAsTable(*ref), outer, domains, true);
    if (const auto function = UnnestName(*ref); ref->column_aliases.empty() && !ref->alias.empty() && detail::FoldAscii(ref->alias) != function)
      for (auto& c : table.rel.columns) c.second_name = c.second_name || c.folded_name == function;
    return {PlannedTable(std::move(table.rel), ref->pos), {{std::move(table.domain), std::move(table.keys)}}};
  }
  if (ref->kind != TableRefKind::Join) {
    auto table = PlanKeyedTable(st, *ref, outer, domains, true);
    return {PlannedTable(std::move(table.rel), ref->pos), {{std::move(table.domain), std::move(table.keys)}}};
  }
  auto left = PlanDerivedTables(st, ref->left, outer, domains, before);
  const detail::TreePtr<TableRefAst> beside = before ? detail::TreePtr<TableRefAst>(CrossJoin(before, left.ref)) : left.ref;
  auto right = PlanDerivedTables(st, ref->right, outer, domains, beside);
  auto out = std::make_shared<TableRefAst>(*ref);
  const auto type = ref->join_type;
  // An ASOF JOIN takes one row of the other side, so it has to be one for its own row of the domain.
  if ((type == JoinType::Inner && !ref->asof) || type == JoinType::Cross) {
    std::ranges::move(right.keys, std::back_inserter(left.keys));
  } else {
    if (type == JoinType::Full) Fail(ref->pos, "a FULL JOIN with a subquery that reads the outer query is not supported", ErrorCode::NotImplemented);
    const bool swapped = type == JoinType::Right || type == JoinType::RightSemi || type == JoinType::RightAnti;
    auto &kept = swapped ? right : left, &other = swapped ? left : right;
    // Each row of the kept side finds the rows for its own row of the domain. So ON compares the keys, and not WHERE,
    // which would remove a kept row that finds none.
    if (!other.keys.empty() && (ref->natural || !ref->using_cols.empty())) {
      Fail(ref->pos, "an outer, semi or ASOF join with USING or NATURAL is not supported if the table that it looks in is a "
                     "subquery that reads the outer query; use ON", ErrorCode::NotImplemented);
    }
    std::vector<ExprAst> on;
    if (ref->on) on.push_back(*ref->on);
    for (const auto& [domain, keys] : other.keys) {
      auto same = std::ranges::find(kept.keys, domain, [](const auto& known) { return known.first; });
      if (same == kept.keys.end()) {
        Query rows = domain->rel.query;
        std::vector<std::string> inner;
        for (const auto& key : domain->keys) inner.push_back(key.inner);
        const auto names = AddColumns(st, rows, JoinKeys(domain->keys, inner));
        Relation values{rows, {}};
        std::vector<Expr> proj;
        for (const auto& name : names) {
          values.columns.push_back(Nameless(HiddenColumn(name, std::ranges::find(rows.schema().fields, name, &Field::name)->type, false)));
          proj.push_back(Col(name));
        }
        values.query = rows.Select(std::move(proj));
        auto table = PlannedTable(std::move(values), ref->pos);
        // What stands first can read the tables before a comma, and only there.
        const auto& leading = FirstTable(*kept.ref);
        const bool behind = leading.lateral || IsUnnest(leading);
        kept.ref = behind ? CrossJoin(kept.ref, std::move(table)) : CrossJoin(std::move(table), kept.ref);
        kept.keys.emplace_back(domain, names);
        same = std::prev(kept.keys.end());
      }
      on.push_back(KeysEqual(same->second, keys, ref->pos));
    }
    if (!on.empty()) out->on = CombineTerms("and", std::move(on));
    if (swapped) left.keys = std::move(right.keys);
  }
  out->left = std::move(left.ref);
  out->right = std::move(right.ref);
  SetNesting(*out);
  return {std::move(out), std::move(left.keys)};
}

}  // namespace

bool PartsReadOuter(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer, bool ctes_known) {
  auto& known = st.FactsOf(query).parts_read_outer;
  if (known) return *known;
  const auto* op = std::get_if<SetOpAst>(&query->body);
  const auto* sel = std::get_if<SelectAst>(&query->body);
  const auto any_part = [&](const auto& test) {
    if (op) return test(op->left) || test(op->right);
    return sel && sel->from && AnyDerivedTable(*sel->from, [&](const TableRefAst& t) {
      return IsUnnest(t) ? ListNames(t, outer) : test(t.subquery);
    });
  };
  bool found = any_part([&](const auto& part) { return NamesOuter(st, *part, outer); });
  if (found) {
    OuterScope scope(st, outer, *query, true);
    const auto look = [&] { return any_part([&](const auto& part) { return PartReadsOuter(st, part, outer); }); };
    if (ctes_known) {
      found = look();
    } else {
      const CteScope ctes = scope.PlanCtes(*query);
      found = look();
    }
  }
  known = found;
  return found;
}

bool ReadsOuter(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer) {
  if (st.reads.further_in.contains(query->pos.offset)) return true;
  if (!NamesOuter(st, *query, outer)) return false;
  if (!std::holds_alternative<SelectAst>(query->body)) return PartsReadOuter(st, query, outer, false);
  auto& facts = st.FactsOf(query);
  if (facts.parts_read_outer == true) return true;
  auto& from = facts.from;
  if (!from) {
    OuterScope scope(st, outer, *query, true);
    const CteScope ctes = scope.PlanCtes(*query);
    auto planned = scope.PlanFromAlone(query);
    if (!planned) return true;
    from = std::move(planned->columns);
  }
  return !FindOuterReads(st, *query, *from, outer).columns.empty();
}

QueryAst PlanPartsForOuter(PlannerState& st, Relation& outer, const QueryAst& query) {
  Domains domains;
  std::vector<ExprAst> conditions;
  if (std::holds_alternative<SetOpAst>(query.body)) {
    TableRefAst whole;
    whole.kind = TableRefKind::Subquery;
    whole.pos = query.pos;
    auto body = std::make_shared<QueryAst>(query);
    body->ctes.clear();
    whole.subquery = std::move(body);
    auto table = PlanKeyedTable(st, whole, outer, domains, false);
    SelectAst sel;
    sel.pos = query.pos;
    for (const auto& c : table.rel.columns)
      if (std::ranges::find(table.keys, c.physical) == table.keys.end()) sel.items.push_back(Item(PhysicalColumn(c.physical, query.pos), c.name));
    sel.where = KeysEqual(table.keys, table.outer_keys, query.pos);
    sel.from = PlannedTable(std::move(table.rel), query.pos);
    return SelectQuery(std::move(sel));
  }
  QueryAst out = query;
  auto& sel = std::get<SelectAst>(out.body);
  if (sel.where) conditions.push_back(std::move(*sel.where));
  if (sel.from->parenthesized && out.order_by.empty() && (out.limit || out.offset)) {
    // (SELECT ... ORDER BY ...) LIMIT: the rows of the query in parentheses, counted once more in their order.
    auto from = std::make_shared<TableRefAst>(*sel.from);
    auto inner = std::make_shared<QueryAst>(*from->subquery);
    if (inner->limit) {
      const auto rest = *inner->limit - std::min(*inner->limit, out.offset);
      out.limit = std::min(rest, out.limit.value_or(rest));
    }
    inner->limit = std::exchange(out.limit, std::nullopt);
    inner->offset += std::min(std::exchange(out.offset, 0), std::numeric_limits<uint64_t>::max() - inner->offset);
    from->subquery = std::move(inner);
    sel.from = std::move(from);
  }
  auto tables = PlanDerivedTables(st, sel.from, outer, domains);
  // A list can name a column that is not the one of the outer query. If that was all, FROM has another mistake, and planning
  // it for the outer rows would come back here again and again.
  if (tables.keys.empty()) FailToRead(st, query);
  sel.from = std::move(tables.ref);
  for (const auto& [domain, keys] : tables.keys) conditions.push_back(KeysEqual(keys, domains.OuterKeys(st, outer, domain), out.pos));
  sel.where = CombineTerms("and", std::move(conditions));
  SetNesting(out);
  return out;
}

// ============================================================================
// Aggregates and group keys of the outer query
// ============================================================================

namespace {

// Calls `f` for the parts of an expression, apart from its subquery. Returns whether that changed one of them.
template <class F>
bool MapParts(ExprAst& ast, const F& f) {
  bool changed = false;
  for (auto& a : ast.args) changed |= f(a);  // for IN, ANY and ALL this is their left side
  if (ast.filter) {
    auto filter = std::make_shared<ExprAst>(*ast.filter);
    if (f(*filter)) ast.filter = std::move(filter), changed = true;
  }
  if (ast.window) {
    auto window = std::make_shared<WindowAst>(*ast.window);
    bool inside = false;
    for (auto& p : window->partition_by) inside |= f(p);
    for (auto& o : window->order_by) inside |= f(o.expr);
    if (inside) ast.window = std::move(window), changed = true;
  }
  return changed;
}

// The derived tables of a FROM with what `f` gives for some of them, and the lists of unnest() with the changes of
// `visit`. Null if nothing changes. `f` is not asked for one with LATERAL.
template <class F, class Visit>
std::shared_ptr<TableRefAst> MapTables(const TableRefAst& ref, const F& f, const Visit& visit) {
  detail::CheckStack(ref.nesting);
  if (ref.kind == TableRefKind::Join) {
    auto left = MapTables(*ref.left, f, visit), right = MapTables(*ref.right, f, visit);
    if (!left && !right) return nullptr;
    auto out = std::make_shared<TableRefAst>(ref);
    if (left) out->left = std::move(left);
    if (right) out->right = std::move(right);
    return out;
  }
  if (IsUnnest(ref)) {
    auto out = std::make_shared<TableRefAst>(ref);
    bool changed = false;
    for (auto& arg : out->func_args) changed |= visit(arg);
    return changed ? out : nullptr;
  }
  if (ref.kind != TableRefKind::Subquery || ref.lateral || ref.planned) return nullptr;
  auto sub = f(ref.subquery);
  if (!sub) return nullptr;
  auto out = std::make_shared<TableRefAst>(ref);
  out->subquery = std::move(sub);
  return out;
}

// A query with what `f` gives for its derived tables or the arms of its set operation, and with the expressions of its
// clauses that `visit` changes. Null if nothing changes. An item keeps the name that it has from its text.
template <class F, class Visit>
std::shared_ptr<QueryAst> MapQuery(const QueryAst& query, const std::vector<ColumnRef>& outer, const F& f, const Visit& visit) {
  auto out = std::make_shared<QueryAst>(query);
  if (auto* op = std::get_if<SetOpAst>(&out->body)) {
    auto left = f(op->left), right = f(op->right);
    if (!left && !right) return nullptr;
    if (left) op->left = std::move(left);
    if (right) op->right = std::move(right);
    return out;
  }
  auto* sel = std::get_if<SelectAst>(&out->body);
  if (!sel) return nullptr;
  bool changed = false;
  if (sel->from)
    if (auto from = MapTables(*sel->from, f, visit)) sel->from = std::move(from), changed = true;
  std::vector<std::string> names;
  for (const auto& it : sel->items) names.push_back(it.expr.kind == ExprKind::Star ? "" : OutputName(it, outer));
  size_t item = 0;
  ForEachClause(*sel, out->order_by, [&](ExprAst& e) {
    const size_t i = item++;  // the items come first
    if (!visit(e)) return;
    changed = true;
    if (i < names.size()) sel->items[i].label = names[i];
  });
  return changed ? out : nullptr;
}

// A column of which only the names are known.
ColumnRef NamedColumnOf(const std::string& qualifier, const std::string& name) {
  ColumnRef out;
  out.qualifier = qualifier;
  out.folded_qualifier = detail::FoldAscii(qualifier);
  out.name = name;
  out.folded_name = detail::FoldAscii(name);
  out.type = Type::Struct({{"field", Type::Int64}});  // it could be one, and then its name can stand before that of a field
  return out;
}

// Adds the names of the columns in a FROM with a derived table that cannot be planned yet, because of what it reads of an
// outer query. They can be more than there are, but none is missing. False if they are not easy to tell.
bool AddNames(PlannerState& st, const QueryAst& query, std::vector<ColumnRef>& out);
bool AddNames(PlannerState& st, const TableRefAst& ref, std::vector<ColumnRef>& out) {
  detail::CheckStack(ref.nesting);
  if (ref.kind == TableRefKind::Join) return AddNames(st, *ref.left, out) && AddNames(st, *ref.right, out);
  if ((ref.lateral && !IsUnnest(ref)) || ref.parenthesized) return false;
  std::vector<ColumnRef> columns;
  if (IsUnnest(ref)) {
    std::vector<std::string> names = ref.column_aliases;
    names.insert(names.end(), {UnnestName(ref), "ordinality"});
    if (!ref.alias.empty()) names.push_back(ref.alias);
    for (const auto& name : names) columns.push_back(NamedColumnOf(ref.alias.empty() ? UnnestName(ref) : ref.alias, name));
  } else if (ref.kind != TableRefKind::Subquery || ref.planned) {
    columns = PlanFromClause(st, &ref).columns;
  } else {
    if (!AddNames(st, *ref.subquery, columns) || ref.column_aliases.size() > columns.size()) return false;
    std::set<std::string> names;
    for (size_t i = 0; i < columns.size(); ++i) {
      auto& c = columns[i];
      c.qualifier = ref.alias;
      c.folded_qualifier = detail::FoldAscii(c.qualifier);
      if (i < ref.column_aliases.size()) c.name = ref.column_aliases[i];
      c.folded_name = detail::FoldAscii(c.name);
      if (!names.insert(c.folded_name).second) return false;  // one of them gets another name
    }
  }
  std::ranges::move(columns, std::back_inserter(out));
  return true;
}
bool AddNames(PlannerState& st, const QueryAst& query, std::vector<ColumnRef>& out) {
  detail::CheckStack(query.nesting);
  if (!query.ctes.empty()) return false;
  if (const auto* op = std::get_if<SetOpAst>(&query.body)) return !op->by_name && AddNames(st, *op->left, out);
  const auto* sel = std::get_if<SelectAst>(&query.body);
  if (!sel || ContainsUnnest(*sel, query.order_by)) return false;
  for (const auto& it : sel->items) {
    if (it.expr.kind == ExprKind::Star) {
      if (!it.exclude.empty() || !it.expr.qualifier.empty() || !sel->from || !AddNames(st, *sel->from, out)) return false;
      continue;
    }
    out.push_back(NamedColumnOf("", OutputName(it, {})));
  }
  return true;
}

// The walk behind ReplaceOuterParts.
class OuterParts {
 public:
  OuterParts(PlannerState& st, const std::vector<ColumnRef>& outer, const ReplaceOuter& replace, const NoteUnclear& unclear)
      : st_(st), outer_(outer), replace_(replace), unclear_(unclear) {}

  std::shared_ptr<QueryAst> Query(const std::shared_ptr<QueryAst>& query) {
    detail::CheckStack(query->nesting);
    OuterScope scope(st_, outer_, *query, true);
    const CteScope ctes = scope.PlanCtes(*query);
    Select select{.query = query, .scope = scope};
    auto out = MapQuery(*query, outer_, [&](const auto& part) { return Query(part); }, [&](ExprAst& e) {
      // An item can use the aliases of those before it, and the other clauses, which come later, all of them.
      const bool changed = Visit(e, select);
      ++select.aliases;
      return changed;
    });
    return out;
  }

 private:
  // A SELECT whose clauses are walked, and the columns of its FROM once something asked for them: null if they are not known.
  struct Select {
    const std::shared_ptr<QueryAst>& query;
    OuterScope& scope;
    std::optional<const std::vector<ColumnRef>*> columns = {};
    std::vector<ColumnRef> names = {};  // for a FROM that cannot be planned alone
    size_t aliases = 0;  // how many items have a name that the current expression can use
  };

  bool Visit(ExprAst& ast, Select& select) {
    detail::CheckStack(ast.nesting);
    if (IsOuter(ast, select)) {
      if (auto with = replace_(ast, around_.size())) {
        ast = std::move(*with);
        return true;
      }
    }
    bool changed = MapParts(ast, [&](ExprAst& part) { return Visit(part, select); });
    if (ast.subquery)
      if (auto subquery = FurtherIn(ast.subquery, select)) ast.subquery = std::move(subquery), changed = true;
    return changed;
  }

  // The columns are needed here already. Further in, a common table expression can have the name of a table.
  std::shared_ptr<QueryAst> FurtherIn(const std::shared_ptr<QueryAst>& query, Select& select) {
    if (!Columns(select)) return nullptr;
    around_.push_back(&select);
    PlanAttempt attempt(st_);
    std::shared_ptr<QueryAst> out;
    try {
      out = Query(query);
      attempt.Succeed();
    } catch (const EngineError&) {  // comes again when the subquery is planned
      attempt.Undo();
    }
    around_.pop_back();
    st_.statement.active.CheckHost();
    return out;
  }

  // Whether an expression reads the outer query only. An alias of the SELECT list goes first in some clauses. So a name
  // that could mean one is left to the planning of the subquery, which knows, and fails if it is the outer column.
  bool IsOuter(const ExprAst& ast, Select& select) {
    if ((ast.kind == ExprKind::Column && around_.empty() && !NamesField(outer_, ast)) || ContainsSubquery(ast) || ContainsWindow(ast)) return false;
    bool some = false, all = true;
    ForEachColumn(ast, [&](const ExprAst& c) {
      if (c.physical.empty() && ScopeHas(outer_, c)) some = true;
      else all = all && IsCurrentDateOrTimestamp(c);  // the time, unless a query further in has such a column
    });
    if (!some || !all) return false;
    if (!Columns(select)) {
      if (unclear_) unclear_(ast);
      return false;
    }
    ForEachColumn(ast, [&](const ExprAst& c) {
      const auto has = [&](const Select* s) { return ScopeHas(**s->columns, c) || (c.qualifier.empty() && NamesItem(*s, c.text)); };
      all = all && !has(&select) && std::ranges::none_of(around_, has);
    });
    return all;
  }
  static bool NamesItem(const Select& select, const std::string& name) {
    const std::span items(std::get<SelectAst>(select.query->body).items);
    return std::ranges::any_of(items.first(std::min(select.aliases, items.size())), [&](const auto& it) {
      return !it.alias.empty() && detail::FoldAscii(it.alias) == detail::FoldAscii(name);
    });
  }

  const std::vector<ColumnRef>* Columns(Select& select) {
    if (select.columns) return *select.columns;
    select.columns = nullptr;
    auto& from = st_.FactsOf(select.query).from;
    if (!from) {
      PlanAttempt attempt(st_);
      try {
        from = select.scope.PlanFrom(*select.query).columns;
        attempt.Succeed();
      } catch (const EngineError&) {
        attempt.Undo();
      }
      st_.statement.active.CheckHost();
    }
    if (from) select.columns = &*from;
    else if (AddNames(st_, *std::get<SelectAst>(select.query->body).from, select.names)) select.columns = &select.names;
    return *select.columns;
  }

  PlannerState& st_;
  const std::vector<ColumnRef>& outer_;
  const ReplaceOuter& replace_;
  const NoteUnclear& unclear_;
  std::vector<const Select*> around_;  // the SELECTs around the one that is walked, up to the subquery itself
};

}  // namespace

std::shared_ptr<QueryAst> ReplaceOuterParts(PlannerState& st, const std::shared_ptr<QueryAst>& sub, const std::vector<ColumnRef>& outer,
                                            const ReplaceOuter& replace, const NoteUnclear& unclear) {
  return OuterParts(st, outer, replace, unclear).Query(sub);
}

bool MapColumnsFurtherIn(ExprAst& ast, const ReplaceColumn& f) {
  detail::CheckStack(ast.nesting);
  bool changed = MapParts(ast, [&](ExprAst& part) { return MapColumnsFurtherIn(part, f); });
  if (!ast.subquery) return changed;
  const auto visit = [&](auto& self, ExprAst& e) -> bool {
    detail::CheckStack(e.nesting);
    if (e.kind == ExprKind::Column) {
      auto with = e.physical.empty() ? std::nullopt : f(e);
      if (with) e = std::move(*with);
      return with.has_value();
    }
    bool inside = MapParts(e, [&](ExprAst& part) { return self(self, part); });
    // Its subqueries are done by a call for the whole expression.
    return inside;
  };
  const auto query = [&](auto& self, const std::shared_ptr<QueryAst>& q) -> std::shared_ptr<QueryAst> {
    detail::CheckStack(q->nesting);
    return MapQuery(*q, {}, [&](const auto& part) { return self(self, part); }, [&](ExprAst& e) {
      const bool here = visit(visit, e);
      return MapColumnsFurtherIn(e, f) || here;
    });
  };
  if (auto subquery = query(query, ast.subquery)) ast.subquery = std::move(subquery), changed = true;
  return changed;
}

// ============================================================================
// LATERAL
// ============================================================================

namespace {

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
  const Query joined = KeepLeft(st, left.query, right.query, type, columns, condition)
                            ? right.query.Join(left.query, table.keys, table.outer_keys, FlipJoinType(type), condition)
                            : left.query.Join(right.query, table.outer_keys, table.keys, type, condition);
  std::vector<Expr> clean;
  for (const auto& c : columns) clean.push_back(Col(c.physical));
  return {joined.Select(std::move(clean)), std::move(columns)};
}

// Whether `test` holds for a condition in the ON of any join in `ref`. A name that means nothing here, or two columns, counts too.
bool AnyOn(const TableRefAst& ref, const std::function<bool(const ExprAst&)>& test) {
  detail::CheckStack();
  if (ref.kind != TableRefKind::Join) return false;
  if (ref.on) {
    try {
      if (std::ranges::any_of(Conjuncts(*ref.on), test)) return true;
    } catch (const EngineError&) {
      return true;
    }
  }
  return AnyOn(*ref.left, test) || AnyOn(*ref.right, test);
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
  if (join.asof) Fail(join.pos, "the second table of an ASOF JOIN cannot be LATERAL", ErrorCode::NotImplemented);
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
  // A condition on `left` alone removes rows before the subquery is planned for them, and one on the subquery alone can
  // move into it. Whether it is one is certain only once the names of both sides are known. If it was not, plan again.
  bool unnest_may_push = true;
  bool& may_push = IsUnnest(lateral) ? unnest_may_push : st.FactsOf(lateral.subquery).push_conditions;
  for (;;) {
    const bool push = may_push;
    std::vector<ExprAst> below;
    Relation left = !push ? PlanFromClause(st, join.left.get())
                          : PlanFromWhere(st, *join.left, [&](const std::vector<ColumnRef>& cols) {
      return below = ConditionsOn(st, cols, where);
    });
    const auto left_names = left.columns;
    std::vector<ExprAst> above;
    std::vector<LateralConditions::Moved> moved;
    std::optional<KeyedTable> table;
    std::shared_ptr<TableRefAst> right;
    if (!IsUnnest(lateral)) {
      const OuterScope scope(st, left_names, *lateral.subquery, true);
      Domains domains;
      if (ReadsOuter(st, lateral.subquery, left_names)) {
        TableRefAst inside = lateral;
        if (push) {
          auto [subquery, conditions] = MoveConditionsInto(st, lateral, left_names, [&](const std::vector<ColumnRef>& cols) {
            auto all = join.on ? Conjuncts(*join.on) : std::vector<ExprAst>();
            // As in ConditionsOn, a name that is ambiguous now can be the column of a table that comes later.
            try {
              if (type != JoinType::Left) std::ranges::move(where(cols), std::back_inserter(all));
            } catch (const EngineError&) {
            }
            return all;
          });
          inside.subquery = std::move(subquery);
          moved = std::move(conditions);
        }
        table = PlanKeyedTable(st, inside, left, domains, false);
      } else {
        st.outer_scopes.back().only_from = true;
      }
      TableRefAst derived = lateral;
      derived.lateral = false;
      right = WithFirstTable(*join.right, PlannedTable(table ? table->rel : PlanFromClause(st, &derived), lateral.pos));
    }
    // Whether `p` was tested in the subquery already, with the columns that its names mean in the join.
    const auto tested = [&](const std::vector<ColumnRef>& columns, const ExprAst& p) {
      const auto found = std::ranges::find_if(moved, [&](const auto& m) { return AstStructurallyEqual(p, m.condition); });
      if (found == moved.end()) return false;
      size_t next = 0;
      bool same = true;
      ForEachColumn(p, [&](const ExprAst& c) {
        const auto* column = NamedColumn(columns, c);
        same = same && column && column->physical == table->rel.columns[found->reads[next]].physical;
        ++next;
      });
      if (same) moved.erase(found);
      return same;
    };
    // The conditions that nobody has tested yet.
    const auto untested = [&](const std::vector<ColumnRef>& columns) {
      std::vector<ExprAst> rest;
      if (join.on) for (const auto& p : Conjuncts(*join.on)) (void)tested(columns, p);
      for (auto& p : where(columns)) {
        if (tested(columns, p)) continue;
        const auto pushed = std::ranges::find_if(below, [&](const ExprAst& q) { return AstStructurallyEqual(p, q); });
        bool same = pushed != below.end();
        ForEachColumn(p, [&](const ExprAst& c) {
          const auto *a = NamedColumn(left_names, c), *b = NamedColumn(columns, c);
          same = same && a && b && a->physical == b->physical;
        });
        if (same) below.erase(pushed);
        else rest.push_back(std::move(p));
      }
      return rest;
    };
    Relation out = [&] {
      if (IsUnnest(lateral) || table) {
        Relation joined = table ? JoinKeyedTable(st, join, left, PlanFromClause(st, right.get()), *table, above)
                                : PlanUnnestJoin(st, join, lateral, std::move(left), above);
        std::ranges::move(untested(joined.columns), std::back_inserter(above));
        return joined;
      }
      // The join is planned together with the conditions that cannot fail. One that can comes after it, so that it sees no
      // more rows than before. If a condition in ON can fail, all of them do: each could change the order of the tables, and so
      // the rows that ON sees.
      bool fixed = st.inferred_params || JoinsCanFail(st, left);
      TableRefAst plain = join;
      plain.left = PlannedTable(std::move(left), join.pos);
      plain.right = std::move(right);
      Relation joined = PlanFromWhere(st, plain, [&](const std::vector<ColumnRef>& columns) {
        const auto can_fail = [&](const ExprAst& p) { return ContainsSubquery(p) || CanFail(st, p, columns); };
        fixed = fixed || AnyOn(plain, can_fail);
        std::vector<ExprAst> safe;
        for (auto& p : untested(columns)) (fixed || can_fail(p) ? above : safe).push_back(std::move(p));
        return safe;
      }, true);
      if (TablesToOrder(joined) > kMostTablesBesideLateral) joined.inputs = nullptr;
      return joined;
    }();
    if (below.empty() && moved.empty()) {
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
  auto& scope = st.outer_scopes.back();
  if (!lateral) scope.select = st.select;
  scope.subquery = sub.pos;
  if (!std::holds_alternative<ValuesAst>(sub.body)) scope.part_of = st.can_plan_again;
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
    const SelectAst* part_of = std::exchange(st.outer_scopes.back().part_of, nullptr);
    ~Reader() {
      st.outer_scopes.back().reader = before;
      st.outer_scopes.back().part_of = part_of;
    }
  } reader{st_};
  return CteScope(st_, sub.ctes);
}

Relation OuterScope::PlanFrom(const QueryAst& sub) {
  st_.outer_scopes.back().reader = "in FROM";
  const auto& sel = std::get<SelectAst>(sub.body);
  const InfoSchemaHintsScope info_hints(st_, sel, {}, std::nullopt, 0);
  Relation from = PlanFromClause(st_, sel.from.get());
  st_.outer_scopes.back().reader = "";
  return from;
}

std::optional<Relation> OuterScope::PlanFromAlone(const std::shared_ptr<QueryAst>& sub) {
  std::exception_ptr error;
  PlanAttempt attempt(st_);
  try {
    auto from = PlanFrom(*sub);
    attempt.Succeed();
    return from;
  } catch (const EngineError&) {
    error = std::current_exception();
  }
  // Not in the handler, as in WithCleanup.
  st_.outer_scopes.back().reader = "";
  if (!attempt.ReadOuter() || !PartsReadOuter(st_, sub, *st_.outer_scopes.back().columns, true)) std::rethrow_exception(std::move(error));
  attempt.Undo();
  return std::nullopt;
}

}  // namespace quixote::sql
