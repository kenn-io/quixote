// SPDX-License-Identifier: MIT
//
// Correlated subqueries that equality joins cannot answer, and LATERAL.
//
// decorrelate.cc answers a subquery that compares its columns with outer columns by joining on
// them. Any other use of an outer column goes through here: another comparison, an outer column
// inside an aggregate, ORDER BY with LIMIT, GROUP BY, a window function, or a read from deeper
// inside the subquery. Such a subquery is planned once for each distinct combination of the outer
// columns it reads. Those combinations are its domain:
//
//   1. The domain is SELECT DISTINCT <the columns read> FROM <the outer rows>.
//   2. The domain joins the FROM of the subquery, where its columns keep their outer names. The
//      planner of a SELECT adds the domain's columns as keys to each GROUP BY, DISTINCT, window
//      and LIMIT, after it has resolved the names and positions that the query wrote. So every
//      combination has rows, groups and ranks of its own.
//   3. The result joins back to the outer rows by equality on the domain's columns.
//
// The rows that step 3 needs are ordinary rows of ordinary operators, so memory limits, spilling
// and cancellation work as in any other join, grouping or sort.
#include <algorithm>
#include <limits>
#include <set>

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

bool SameName(const std::string& a, const std::string& b) { return detail::FoldAscii(a) == detail::FoldAscii(b); }

// ============================================================================
// Which outer columns a subquery reads
// ============================================================================

// Calls `f` for every column reference in an expression or query, its subqueries included, until
// one call returns true.
template <class F>
class AnyColumn {
 public:
  explicit AnyColumn(F f) : f_(std::move(f)) {}
  bool operator()(const ExprAst& e) {
    if (e.kind == ExprKind::Column) return f_(e);
    return In(e.args) || (e.filter && (*this)(*e.filter)) || (e.window && (*this)(*e.window)) ||
           (e.subquery && (*this)(*e.subquery));
  }
  bool operator()(const QueryAst& q) {
    if (In(q.order_by) || In(q.ctes)) return true;
    if (const auto* s = std::get_if<SelectAst>(&q.body)) {
      return In(s->items) || In(s->distinct_on) || (s->from && (*this)(*s->from)) || (s->where && (*this)(*s->where)) ||
             In(s->group_by) || In(s->grouping_sets) || (s->having && (*this)(*s->having)) || In(s->windows) ||
             (s->qualify && (*this)(*s->qualify));
    }
    if (const auto* op = std::get_if<SetOpAst>(&q.body)) return (*this)(*op->left) || (*this)(*op->right);
    return In(std::get<ValuesAst>(q.body).rows);
  }
  bool operator()(const TableRefAst& ref) {
    if (ref.kind == TableRefKind::Join) return (*this)(*ref.left) || (*this)(*ref.right) || (ref.on && (*this)(*ref.on));
    return ref.subquery && (*this)(*ref.subquery);
  }

 private:
  bool operator()(const OrderAst& o) { return (*this)(o.expr); }
  bool operator()(const SelectItemAst& it) { return (*this)(it.expr); }
  bool operator()(const CteAst& c) { return (*this)(*c.query); }
  bool operator()(const WindowAst& w) { return In(w.partition_by) || In(w.order_by); }
  bool operator()(const NamedWindowAst& w) { return (*this)(w.spec); }
  bool operator()(const std::vector<ExprAst>& list) { return In(list); }
  template <class T>
  bool In(const std::vector<T>& list) {
    return std::ranges::any_of(list, [&](const T& x) { return (*this)(x); });
  }
  F f_;
};

class ReadsFinder {
 public:
  ReadsFinder(PlannerState& st, const std::vector<ColumnRef>& outer) : st_(st), outer_(outer) {}

  OuterReads Find(const QueryAst& q) {
    OuterReads out;
    // A cheap test by name alone. Most subqueries read nothing and stop here.
    AnyColumn mentioned([&](const ExprAst& e) {
      return e.physical.empty() ? ScopeHas(outer_, e)
                                : std::ranges::find(outer_, e.physical, &ColumnRef::physical) != outer_.end();
    });
    if (!mentioned(q)) return out;
    NoteQualifiers(q);
    // Naming the tables of the subquery must not renumber the columns of the real plan.
    const auto next_col_id = st_.next_col_id;
    Visit(q);
    st_.next_col_id = next_col_id;
    out.columns.assign(used_.begin(), used_.end());
    out.nested = nested_;
    out.scope = std::move(top_scope_);
    return out;
  }

  // Whether an expression over tables with the columns `scope` reads an outer column.
  bool Reads(const ExprAst& expr, const std::vector<ColumnRef>& scope) {
    scopes_.push_back({scope, {}});
    used_.clear();
    Visit(expr);
    scopes_.pop_back();
    return !used_.empty();
  }

  // Whether one of the common table expressions of `q` reads an outer column.
  bool CtesRead(const QueryAst& q) {
    NoteQualifiers(q);
    used_.clear();
    const auto next_col_id = st_.next_col_id;
    const size_t names = PushCtes(q, true);
    ctes_.resize(names);
    st_.next_col_id = next_col_id;
    return !used_.empty();
  }

  // Scope() needs the type of a subquery's column only where `name.field` in `q` could mean it.
  void NoteQualifiers(const QueryAst& q) {
    AnyColumn note([&](const ExprAst& e) {
      if (!e.qualifier.empty()) qualifiers_.insert(detail::FoldAscii(e.qualifier));
      return false;
    });
    (void)note(q);
  }

  // The columns of a FROM clause by name.
  std::vector<ColumnRef> Scope(const TableRefAst* from) {
    if (!from) return {};
    if (from->planned) return from->planned->columns;
    if (from->kind == TableRefKind::Join) {
      return JoinScope(*from, Scope(from->left.get()), Scope(from->right.get()));
    }
    const Cte* cte = nullptr;
    if (from->kind == TableRefKind::Table && from->catalog.empty() && from->schema.empty()) {
      const auto found = std::ranges::find_if(ctes_.rbegin(), ctes_.rend(), [&](const Cte& c) { return SameName(c.name, from->name); });
      if (found != ctes_.rend()) cte = &*found;
    }
    if (from->kind != TableRefKind::Subquery && !cte) return PlanFromClause(st_, from).columns;
    auto names = !from->column_aliases.empty() ? from->column_aliases : cte ? cte->names : OutputNames(*from->subquery);
    const std::string qualifier = from->alias.empty() ? from->name : from->alias;
    std::vector<ColumnRef> out;
    for (const auto& name : names) {
      out.push_back({qualifier, detail::FoldAscii(qualifier), name, detail::FoldAscii(name), "", Type::Int64});
    }
    if (std::ranges::any_of(out, [&](const auto& c) { return qualifiers_.contains(c.folded_name); })) {
      SetTypes(cte ? *cte->query : *from->subquery, out);
    }
    return out;
  }

  std::vector<std::string> OutputNames(const QueryAst& q) {
    const size_t before = PushCtes(q, false);
    std::vector<std::string> out;
    if (const auto* s = std::get_if<SelectAst>(&q.body)) {
      const auto scope = Scope(s->from.get());
      for (const auto& it : s->items) {
        if (it.expr.kind != ExprKind::Star) {
          out.push_back(it.alias.empty() ? ExprDefaultName(it.expr, scope) : it.alias);
          continue;
        }
        for (const auto& c : scope) {
          const bool shown = it.expr.qualifier.empty() ? !c.hidden : SameName(c.qualifier, it.expr.qualifier);
          const bool excluded = std::ranges::any_of(it.exclude, [&](const ExprAst& e) {
            return SameName(e.text, c.name) && (e.qualifier.empty() || SameName(e.qualifier, c.qualifier));
          });
          if (!c.level && shown && !excluded) out.push_back(c.name);
        }
      }
    } else if (const auto* op = std::get_if<SetOpAst>(&q.body)) {
      out = OutputNames(*op->left);
      if (op->by_name) {
        for (auto& name : OutputNames(*op->right)) {
          if (std::ranges::none_of(out, [&](const auto& other) { return SameName(name, other); })) {
            out.push_back(std::move(name));
          }
        }
      }
    } else {
      const auto& rows = std::get<ValuesAst>(q.body).rows;
      for (size_t i = 0; !rows.empty() && i < rows[0].size(); ++i) out.push_back("col" + std::to_string(i + 1));
    }
    ctes_.resize(before);
    return out;
  }

 private:
  // What the tables of a query provide, and the aliases of its SELECT list.
  struct Names {
    std::vector<ColumnRef> columns;
    std::vector<std::string> aliases;
  };
  struct Cte {
    std::string name;
    std::vector<std::string> names;
    const QueryAst* query;
  };

  static std::vector<ColumnRef> JoinScope(const TableRefAst& join, std::vector<ColumnRef> left,
                                          std::vector<ColumnRef> right) {
    const auto type = join.join_type;
    if (type == JoinType::RightSemi || type == JoinType::RightAnti) return right;
    if (type != JoinType::LeftSemi && type != JoinType::LeftAnti) std::ranges::move(right, std::back_inserter(left));
    return left;
  }

  // Plans a subquery for the types of its columns. One that cannot be planned on its own reads
  // the outer query itself, and its columns then count as structs, so that a name they could own
  // is never taken for an outer column.
  void SetTypes(const QueryAst& q, std::vector<ColumnRef>& columns) {
    try {
      const auto planned = PlanQuery(st_, q).columns;
      for (size_t i = 0; i < columns.size() && i < planned.size(); ++i) columns[i].type = planned[i].type;
    } catch (const EngineError&) {
      for (auto& c : columns) c.type = Type::Struct({{"", Type::Int64, true, {}}});
    }
  }

  size_t PushCtes(const QueryAst& q, bool visit) {
    const size_t before = ctes_.size();
    for (const auto& cte : q.ctes) {
      if (visit) Nested([&] { Visit(*cte.query); });
      ctes_.push_back({cte.name, cte.column_aliases.empty() ? OutputNames(*cte.query) : cte.column_aliases, cte.query.get()});
    }
    return before;
  }

  template <class V>
  void Nested(V visit) {
    ++depth_;
    visit();
    --depth_;
  }

  void Visit(const QueryAst& q) {
    const size_t before = PushCtes(q, true);
    if (const auto* s = std::get_if<SelectAst>(&q.body)) {
      Visit(*s, q.order_by);
    } else if (const auto* op = std::get_if<SetOpAst>(&q.body)) {
      Nested([&] { Visit(*op->left); Visit(*op->right); });
    } else {
      Nested([&] { for (const auto& row : std::get<ValuesAst>(q.body).rows) for (const auto& e : row) Visit(e); });
    }
    ctes_.resize(before);
  }

  void Visit(const SelectAst& select, const std::vector<OrderAst>& order_by) {
    std::vector<ColumnRef> scope;
    if (select.from) Nested([&] { scope = VisitFrom(*select.from); });
    if (!depth_) top_scope_ = scope;
    // A name that the SELECT list defines is that before it is an outer column.
    const SelectAst s = ResolveSubqueryAliases(select, scope);
    scopes_.push_back({std::move(scope), {}});
    for (const auto& it : s.items) scopes_.back().aliases.push_back(detail::FoldAscii(it.alias));
    for (const auto& it : s.items) Visit(it.expr);
    if (s.where) Visit(*s.where);
    if (s.having) Visit(*s.having);
    if (s.qualify) Visit(*s.qualify);
    for (const auto& w : s.windows) Visit(w.spec);
    // ResolveSubqueryAliases leaves a name on its own to the clause that has it.
    auto visit_name = [&](const ExprAst& e) {
      const bool alias = e.kind == ExprKind::Column && e.qualifier.empty() && e.physical.empty() &&
                         std::ranges::any_of(s.items, [&](const auto& it) { return SameName(it.alias, e.text); });
      if (!alias) Visit(e);
    };
    for (const auto& e : s.distinct_on) visit_name(e);
    for (const auto& e : s.group_by) visit_name(e);
    for (const auto& set : s.grouping_sets) for (const auto& e : set) visit_name(e);
    for (const auto& o : order_by) {
      if (o.expr.kind == ExprKind::Star) continue;  // ORDER BY ALL
      ExprAst key = o.expr;
      if (key.kind != ExprKind::Column) ResolveAliases(key, s.items, scopes_.back().columns);
      visit_name(key);
    }
    scopes_.pop_back();
  }

  // Visits a FROM clause and returns its columns. ON sees both sides of its join, a LATERAL
  // subquery the tables on its left, and any other subquery none of its neighbors.
  std::vector<ColumnRef> VisitFrom(const TableRefAst& ref) {
    if (ref.kind != TableRefKind::Join) {
      if (ref.subquery) Visit(*ref.subquery);
      return Scope(&ref);
    }
    auto left = VisitFrom(*ref.left);
    std::vector<ColumnRef> right;
    if (ref.right->lateral) {
      scopes_.push_back({left, {}});
      right = VisitFrom(*ref.right);
      scopes_.pop_back();
    } else {
      right = VisitFrom(*ref.right);
    }
    if (ref.on) {
      scopes_.push_back({left, {}});
      scopes_.back().columns.insert(scopes_.back().columns.end(), right.begin(), right.end());
      Visit(*ref.on);
      scopes_.pop_back();
    }
    return JoinScope(ref, std::move(left), std::move(right));
  }

  void Visit(const WindowAst& w) {
    for (const auto& p : w.partition_by) Visit(p);
    for (const auto& o : w.order_by) Visit(o.expr);
  }

  void Visit(const ExprAst& e) {
    if (e.kind == ExprKind::Column) return Reference(e);
    for (const auto& a : e.args) Visit(a);
    if (e.filter) Visit(*e.filter);
    if (e.window) Visit(*e.window);
    if (e.subquery) Nested([&] { Visit(*e.subquery); });
  }

  void Use(const ColumnRef* c) {
    used_.insert(static_cast<size_t>(c - outer_.data()));
    nested_ = nested_ || depth_ > 0;
  }

  void Reference(const ExprAst& e) {
    if (!e.physical.empty()) {
      const auto found = std::ranges::find(outer_, e.physical, &ColumnRef::physical);
      if (found != outer_.end()) Use(&*found);
      return;
    }
    if (std::ranges::any_of(scopes_, [&](const auto& scope) { return ScopeHas(scope.columns, e); })) return;
    if (!ScopeHas(outer_, e)) return;
    for (size_t i = 0; e.qualifier.empty() && i + 1 < scopes_.size(); ++i) {
      if (std::ranges::find(scopes_[i].aliases, detail::FoldAscii(e.text)) != scopes_[i].aliases.end()) {
        Fail(e.pos, "a subquery cannot use the alias '" + e.text + "' of the query around it", ErrorCode::NotImplemented);
      }
    }
    if (const auto* c = FindColumn(outer_, e).column) return Use(c);
    (void)ResolveColumn(outer_, e.qualifier, e.text, e.pos);  // ambiguous
  }

  PlannerState& st_;
  const std::vector<ColumnRef>& outer_;
  std::vector<Names> scopes_;
  std::vector<Cte> ctes_;
  std::vector<ColumnRef> top_scope_;
  std::set<std::string> qualifiers_;
  std::set<size_t> used_;
  int depth_ = 0;
  bool nested_ = false;
};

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
  std::vector<Expr> proj;
  if (!distinct) {
    // A list or struct cannot be a key. Number the outer rows and plan the subquery for each one.
    const std::string row = st.FreshCol("__row"), inner = st.FreshCol("__dc");
    outer.query = source = outer.query.Window({}, {}, {RowNumber().Alias(row)});
    outer.columns.push_back(HiddenColumn(row, Type::Int64, false));
    proj.push_back(Col(row).Alias(inner));
    read.push_back(HiddenColumn(inner, Type::Int64, false));
    read.back().level = 1;
    keys.push_back({row, inner, Type::Int64, false});
  }
  for (size_t i = 0; i < columns.size(); ++i) {
    ColumnRef c = outer.columns[columns[i]];
    const std::string inner = st.FreshCol("__dc");
    proj.push_back(Col(c.physical).Alias(inner));
    if (distinct) keys.push_back({c.physical, inner, c.type, nullable[i]});
    c.physical = inner;
    ++c.level;
    read.push_back(std::move(c));
  }
  Query rows = source.Select(std::move(proj));
  if (distinct) rows = rows.Distinct();
  return {{detail::QueryAccess::ReadWhole(rows), std::move(read)}, std::move(keys)};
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

Rows PlanRows(PlannerState& st, const QueryAst& q, const Domain& domain);

ExprAst And(ExprAst a, ExprAst b) {
  ExprAst out;
  out.kind = ExprKind::Binary;
  out.pos = a.pos;
  out.text = "and";
  out.args = {std::move(a), std::move(b)};
  return out;
}

// left[0] = right[0] AND left[1] = right[1] ... on columns that are never NULL.
ExprAst KeysEqual(const std::vector<std::string>& left, const std::vector<std::string>& right, Position pos) {
  std::optional<ExprAst> out;
  for (size_t i = 0; i < left.size(); ++i) {
    ExprAst equal;
    equal.kind = ExprKind::Binary;
    equal.pos = pos;
    equal.text = "=";
    equal.args = {PhysicalColumn(left[i], pos), PhysicalColumn(right[i], pos)};
    out = out ? And(std::move(*out), std::move(equal)) : std::move(equal);
  }
  return *out;
}

// The rows of a subquery in FROM under the names of its alias, with the keys that join them to the
// rows they were planned for. `outer` gets the same keys.
struct KeyedTable {
  Relation rel;
  std::vector<std::string> outer_keys, keys;
};
KeyedTable PlanTableFor(PlannerState& st, const TableRefAst& ref, Relation& outer, const std::vector<size_t>& reads) {
  const Domain domain = MakeDomain(st, outer, reads);
  Rows rows = PlanRows(st, *ref.subquery, domain);
  auto outer_keys = OuterKeys(st, outer, domain);
  auto keys = AddColumns(st, rows.rel.query, JoinKeys(domain.keys, rows.keys));
  const auto& aliases = ref.column_aliases;
  if (!aliases.empty() && aliases.size() != rows.rel.columns.size()) {
    Fail(ref.pos, "column alias list has " + std::to_string(aliases.size()) + " names, expected " +
                      std::to_string(rows.rel.columns.size()));
  }
  std::vector<Expr> proj;
  std::vector<ColumnRef> columns;
  for (size_t i = 0; i < rows.rel.columns.size(); ++i) {
    ColumnRef c = rows.rel.columns[i];
    const std::string physical = st.FreshCol("__c");
    proj.push_back(Col(c.physical).Alias(physical));
    c.physical = physical;
    c.qualifier = ref.alias;
    c.folded_qualifier = detail::FoldAscii(c.qualifier);
    if (!aliases.empty()) c.name = aliases[i];
    c.folded_name = detail::FoldAscii(c.name);
    columns.push_back(std::move(c));
  }
  for (const auto& key : keys) proj.push_back(Col(key));
  return {{rows.rel.query.Select(std::move(proj)), std::move(columns)}, std::move(outer_keys), std::move(keys)};
}

// Adds the domain to a FROM clause, on the left of everything that can read it.
class DomainInFrom {
 public:
  DomainInFrom(PlannerState& st, const Domain& domain, const QueryAst& q, SelectAst& sel)
      : finder_(st, domain.rel.columns), st_(st), base_(domain.rel), sel_(sel), leaf_(std::make_shared<TableRefAst>()) {
    finder_.NoteQualifiers(q);
    leaf_->pos = sel.pos;
    sel.from = Attach(sel.from.get());
    leaf_->planned = std::make_shared<const Relation>(std::move(base_));
  }

 private:
  std::shared_ptr<TableRefAst> Attach(const TableRefAst* from) {
    if (!from) return leaf_;
    if (from->kind != TableRefKind::Join) return Before(*from);
    const auto type = from->join_type;
    const bool inner = type == JoinType::Inner || type == JoinType::Cross;
    if (!Reads(*from) && (!inner || !from->using_cols.empty())) return Before(*from);
    if (!inner && type != JoinType::Left && type != JoinType::LeftSemi && type != JoinType::LeftAnti) {
      Fail(from->pos, "a RIGHT or FULL JOIN in a correlated subquery cannot read the outer query",
           ErrorCode::NotImplemented);
    }
    if (from->right->kind == TableRefKind::Join && Reads(*from->right)) {
      Fail(from->right->pos, "a join in parentheses in a correlated subquery cannot read the outer query",
           ErrorCode::NotImplemented);
    }
    auto out = std::make_shared<TableRefAst>(*from);
    out->left = Attach(from->left.get());
    JoinTable(*out, *from->right);
    return out;
  }

  // Whether an ON or a subquery of a FROM clause reads the outer query.
  bool Reads(const TableRefAst& ref) {
    if (ref.kind != TableRefKind::Join) return !TableReads(ref).empty();
    return Reads(*ref.left) || Reads(*ref.right) || (ref.on && finder_.Reads(*ref.on, finder_.Scope(&ref)));
  }
  std::vector<size_t> TableReads(const TableRefAst& ref) {
    if (!ref.subquery) return {};
    return ReadsFinder(st_, base_.columns).Find(*ref.subquery).columns;
  }

  std::shared_ptr<TableRefAst> Before(const TableRefAst& ref) {
    auto out = std::make_shared<TableRefAst>();
    out->kind = TableRefKind::Join;
    out->pos = ref.pos;
    out->join_type = JoinType::Cross;
    out->comma_join = true;
    out->left = leaf_;
    JoinTable(*out, ref);
    return out;
  }

  // Sets the right side of `join`. A subquery that reads the outer query without LATERAL does not
  // see the other tables, so it is planned for the domain alone and joins it on the domain's keys.
  void JoinTable(TableRefAst& join, const TableRefAst& table) {
    join.right = std::make_shared<TableRefAst>(table);
    const auto reads = table.lateral || table.kind == TableRefKind::Join ? std::vector<size_t>{} : TableReads(table);
    if (reads.empty()) return;
    auto planned = PlanTableFor(st_, table, base_, reads);
    for (const auto& key : planned.keys) {
      const auto& fields = planned.rel.query.schema().fields;
      planned.rel.columns.push_back(HiddenColumn(key, std::ranges::find(fields, key, &Field::name)->type, false));
    }
    join.right = PlannedTable(std::move(planned.rel), table.pos);
    ExprAst on = KeysEqual(planned.keys, planned.outer_keys, table.pos);
    const bool inner = join.join_type == JoinType::Inner || join.join_type == JoinType::Cross;
    if (!join.using_cols.empty()) {
      if (!inner) {
        Fail(join.pos, "an outer join with USING in a correlated subquery cannot read the outer query",
             ErrorCode::NotImplemented);
      }
      sel_.where = sel_.where ? And(std::move(on), std::move(*sel_.where)) : std::move(on);
      return;
    }
    if (join.join_type == JoinType::Cross) join.join_type = JoinType::Inner;
    join.comma_join = false;
    join.on = join.on ? And(std::move(on), std::move(*join.on)) : std::move(on);
  }

  ReadsFinder finder_;
  PlannerState& st_;
  Relation base_;
  SelectAst& sel_;
  std::shared_ptr<TableRefAst> leaf_;
};

QueryAst SelectQuery(SelectAst select) {
  QueryAst out;
  out.pos = select.pos;
  out.body = std::move(select);
  return out;
}

SelectItemAst Item(ExprAst expr, std::string alias) {
  SelectItemAst out;
  out.expr = std::move(expr);
  out.alias = std::move(alias);
  return out;
}

// `SELECT *` from planned rows and their keys, to use as one side of a set operation. `names` are
// the keys' names in it.
std::shared_ptr<QueryAst> RowsQuery(Rows rows, const std::vector<std::string>& names, Position pos) {
  for (size_t i = 0; i < names.size(); ++i) {
    const auto& fields = rows.rel.query.schema().fields;
    auto c = HiddenColumn(rows.keys[i], std::ranges::find(fields, rows.keys[i], &Field::name)->type, true);
    c.hidden = false;
    c.name = names[i];
    c.folded_name = detail::FoldAscii(c.name);
    rows.rel.columns.push_back(std::move(c));
  }
  SelectAst s;
  s.pos = pos;
  s.from = PlannedTable(std::move(rows.rel), pos);
  ExprAst star;
  star.kind = ExprKind::Star;
  star.pos = pos;
  s.items.push_back(Item(std::move(star), ""));
  return std::make_shared<QueryAst>(SelectQuery(std::move(s)));
}

Rows PlanSetOpRows(PlannerState& st, const SetOpAst& op, const QueryAst& q, const Domain& domain) {
  Rows left = PlanRows(st, *op.left, domain), right = PlanRows(st, *op.right, domain);
  if (!op.by_name && left.rel.columns.size() != right.rel.columns.size()) {
    Fail(op.pos, "set operation inputs must have the same number of columns (" +
                     std::to_string(left.rel.columns.size()) + " vs " + std::to_string(right.rel.columns.size()) + ")");
  }
  std::vector<std::string> names;  // the same on both sides, for BY NAME
  for (size_t i = 0; i < left.keys.size(); ++i) names.push_back(st.FreshCol("__dk"));
  SetOpAst both = op;
  both.left = RowsQuery(std::move(left), names, op.pos);
  both.right = RowsQuery(std::move(right), names, op.pos);
  QueryAst query;
  query.pos = q.pos;
  query.body = std::move(both);
  Relation rel = PlanQuery(st, query);
  std::vector<std::string> keys;
  for (const auto& name : names) {
    const auto key = std::ranges::find(rel.columns, name, &ColumnRef::name);
    keys.push_back(key->physical);
    rel.columns.erase(key);
  }
  const size_t own = rel.columns.size();
  std::vector<SortKey> order;
  for (const auto& o : ExpandOrderByAll(q.order_by, own)) {
    const ColumnRef* c = nullptr;
    if (o.expr.kind == ExprKind::Number && !o.expr.flag) {
      const int64_t position = ParseSqlInt64(o.expr.text, o.expr.pos);
      if (position < 1 || static_cast<size_t>(position) > own) Fail(o.expr.pos, "ORDER BY position out of range");
      c = &rel.columns[static_cast<size_t>(position - 1)];
    } else {
      c = ResolveColumn(rel.columns, o.expr.qualifier, o.expr.text, o.expr.pos);
    }
    order.push_back({c->physical, o.descending, o.nulls_first});
  }
  if (q.limit || q.offset) rel.query = LimitForDomain(st, rel.query, keys, std::move(order), q.limit, q.offset);
  return {{std::move(rel.query), std::move(rel.columns)}, std::move(keys), q.limit && *q.limit <= 1};
}

// VALUES as the UNION ALL of a SELECT for each row.
QueryAst ValuesAsSelects(const ValuesAst& values) {
  std::shared_ptr<QueryAst> out;
  for (const auto& row : values.rows) {
    if (row.size() != values.rows[0].size()) Fail(values.pos, "all VALUES rows must have the same number of columns");
    SelectAst s;
    s.pos = values.pos;
    for (size_t i = 0; i < row.size(); ++i) s.items.push_back(Item(row[i], "col" + std::to_string(i + 1)));
    auto next = std::make_shared<QueryAst>(SelectQuery(std::move(s)));
    if (!out) {
      out = std::move(next);
      continue;
    }
    SetOpAst both;
    both.pos = values.pos;
    both.left = std::move(out);
    both.right = std::move(next);
    out = std::make_shared<QueryAst>();
    out->pos = values.pos;
    out->body = std::move(both);
  }
  if (!out) Fail(values.pos, "VALUES requires at least one row");
  return *out;
}

Rows PlanRows(PlannerState& st, const QueryAst& q, const Domain& domain) {
  if (!q.ctes.empty() && ReadsFinder(st, domain.rel.columns).CtesRead(q)) {
    Fail(q.pos, "a common table expression in a correlated subquery cannot read the outer query",
         ErrorCode::NotImplemented);
  }
  const CteScope ctes(st, q.ctes);
  if (const auto* op = std::get_if<SetOpAst>(&q.body)) return PlanSetOpRows(st, *op, q, domain);
  if (const auto* values = std::get_if<ValuesAst>(&q.body)) {
    QueryAst selects = ValuesAsSelects(*values);
    selects.order_by = q.order_by;
    selects.limit = q.limit;
    selects.offset = q.offset;
    return PlanRows(st, selects, domain);
  }
  SelectAst sel = std::get<SelectAst>(q.body);
  DomainRows rows{domain, {}, !sel.from};
  for (const auto& key : domain.keys) rows.keys.push_back(key.inner);
  DomainInFrom(st, domain, q, sel);
  Relation rel = PlanSelectForDomain(st, sel, q, rows);
  return {std::move(rel), std::move(rows.keys), rows.single};
}

}  // namespace

void KeepOuterRows(Relation& rel) {
  if (!rel.added || !SameQuery(rel.query, rel.added->after)) rel.added = {rel.query, rel.query};
}

void PartitionByDomain(ExprAst& ast, const Domain& domain) {
  for (auto& a : ast.args) PartitionByDomain(a, domain);
  if (!ast.window) return;
  ast.window = std::make_shared<WindowAst>(*ast.window);
  for (const auto& key : domain.keys) ast.window->partition_by.push_back(PhysicalColumn(key.inner, ast.pos));
}

void RejectOuterAggregates(const ExprAst& ast, const std::vector<ColumnRef>& cols) {
  if (!IsAggregateCall(ast)) {
    for (const auto& a : ast.args) RejectOuterAggregates(a, cols);
    if (ast.window) {
      for (const auto& p : ast.window->partition_by) RejectOuterAggregates(p, cols);
      for (const auto& o : ast.window->order_by) RejectOuterAggregates(o.expr, cols);
    }
    return;
  }
  bool own = false, outer = false;
  AnyColumn note([&](const ExprAst& e) {
    if (const auto* c = FindColumn(cols, e).column; c && e.physical.empty()) (c->level ? outer : own) = true;
    return false;
  });
  (void)note(ast);
  if (outer && !own) {
    Fail(ast.pos, "an aggregate that reads only columns of the outer query belongs to the outer query, "
                  "which is not supported", ErrorCode::NotImplemented);
  }
}

void CheckGroupedReads(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& before,
                       const GroupEnv& group) {
  for (const auto& a : ast.args) CheckGroupedReads(st, a, before, group);
  if (!ast.subquery) return;
  for (const size_t i : FindOuterReads(st, *ast.subquery, before).columns) {
    const auto& c = before[i];
    const bool grouped = std::ranges::any_of(group.keys, [&](const auto& key) {
      if (!key.ast || key.ast->kind != ExprKind::Column) return false;
      const auto* column = key.ast->physical.empty() ? FindColumn(before, *key.ast).column : nullptr;
      return column ? column->physical == c.physical : key.ast->physical == c.physical;
    });
    if (!c.level && !grouped) {
      Fail(ast.pos, "column '" + c.name + "' must appear in the GROUP BY clause or be used in an aggregate function");
    }
  }
}

void RestoreEmptyGroups(PlannerState& st, Relation& rel, const DomainRows& rows, const GroupEnv& group) {
  // The domain under the names that its columns have as group keys.
  std::vector<Expr> proj;
  std::set<std::string> from_domain;
  for (const auto& c : rows.domain.rel.columns) {
    for (const auto& key : group.keys) {
      if (!key.ast || key.ast->physical != c.physical) continue;
      proj.push_back(Col(c.physical).Alias(key.physical));
      from_domain.insert(key.physical);
      break;
    }
  }
  Query left = rows.domain.rel.query.Select(std::move(proj));
  const auto left_keys = AddColumns(st, left, JoinKeys(rows.domain.keys, rows.keys));
  Query right = rel.query;
  const auto right_keys = AddColumns(st, right, JoinKeys(rows.domain.keys, rows.keys));
  std::vector<Expr> values, out;
  for (const auto& c : rel.columns) {
    const auto agg = std::ranges::find(group.aggs, c.physical, &AggBinding::physical);
    const bool counts = agg != group.aggs.end() && agg->is_count;
    if (!from_domain.contains(c.physical)) values.push_back(Col(c.physical));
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

OuterReads FindOuterReads(PlannerState& st, const QueryAst& sub, const std::vector<ColumnRef>& outer) {
  return ReadsFinder(st, outer).Find(sub);
}

Unnested UnnestSubquery(PlannerState& st, Relation& outer, const QueryAst& sub, const OuterReads& reads) {
  const Domain domain = MakeDomain(st, outer, reads.columns);
  Rows rows = PlanRows(st, sub, domain);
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

Relation PlanLateralJoin(PlannerState& st, const TableRefAst& join, const WhereConjuncts& where) {
  const auto type = join.join_type;
  if (type != JoinType::Inner && type != JoinType::Cross && type != JoinType::Left) {
    Fail(join.pos, "a LATERAL join must be INNER or LEFT");
  }
  if (!join.using_cols.empty()) Fail(join.pos, "a LATERAL join with USING is not supported", ErrorCode::NotImplemented);
  // A condition on the left tables alone removes rows before the subquery is planned for them. A
  // name that the subquery defines as well is its own, or ambiguous.
  static const std::vector<ColumnRef> no_columns;
  ReadsFinder finder(st, no_columns);
  const auto next_col_id = st.next_col_id;
  const auto left_names = finder.Scope(join.left.get());
  auto defined = join.right->column_aliases;
  if (defined.empty()) defined = finder.OutputNames(*join.right->subquery);
  auto preds = where(finder.Scope(&join));
  st.next_col_id = next_col_id;
  std::vector<ExprAst> below, above;
  for (auto& p : preds) {
    bool named = false;
    AnyColumn elsewhere([&](const ExprAst& e) {
      named = true;
      return !e.physical.empty() || !ScopeHas(left_names, e) || SameName(e.qualifier, join.right->alias) ||
             std::ranges::any_of(defined, [&](const auto& name) {
               return SameName(name, e.qualifier.empty() ? e.text : e.qualifier);
             });
    });
    const bool left_only = !ContainsSubquery(p) && !elsewhere(p) && named;
    (left_only ? below : above).push_back(std::move(p));
  }
  Relation left = PlanFromWithPredicates(st, *join.left, std::move(below));
  const auto reads = FindOuterReads(st, *join.right->subquery, left.columns);
  if (reads.columns.empty()) {
    TableRefAst plain = join;
    plain.left = PlannedTable(std::move(left), join.pos);
    plain.right = std::make_shared<TableRefAst>(*join.right);
    plain.right->lateral = false;
    return PlanFromWithPredicates(st, plain, std::move(above));
  }

  std::vector<ColumnRef> columns = left.columns;
  auto table = PlanTableFor(st, *join.right, left, reads.columns);
  for (auto& c : table.rel.columns) {
    c.nullable = c.nullable || type == JoinType::Left;
    columns.push_back(std::move(c));
  }
  const Query& right = table.rel.query;
  std::optional<Expr> condition;
  if (join.on) {
    for (auto& p : Conjuncts(*join.on)) {
      if (type != JoinType::Left) {
        above.insert(above.begin(), std::move(p));
        continue;
      }
      auto bound = CoerceTo(st, BindExpr(st, p, columns, nullptr, nullptr, Type::Boolean), Type::Boolean, p.pos);
      condition = condition ? condition->And(std::move(bound.expr)) : std::move(bound.expr);
    }
  }
  const auto join_type = type == JoinType::Left ? JoinType::Left : JoinType::Inner;
  const bool flip = !st.inferred_params && (!condition || IsNonThrowingBound(columns, *condition)) &&
                    EstimateCardinality(left.query) < EstimateCardinality(right);
  const Query joined = flip ? right.Join(left.query, table.keys, table.outer_keys, FlipJoinType(join_type), condition)
                            : left.query.Join(right, table.outer_keys, table.keys, join_type, condition);
  std::vector<Expr> clean;
  for (const auto& c : columns) clean.push_back(Col(c.physical));
  Relation out{joined.Select(std::move(clean)), std::move(columns)};
  ApplyConjuncts(st, out, std::move(above));
  return out;
}

}  // namespace quixote::sql
