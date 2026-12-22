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
//   2. The domain joins the FROM of the subquery, where its columns keep their outer names. Each
//      GROUP BY, DISTINCT, window and LIMIT also gets the domain's columns as keys, so every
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

class ReadsFinder {
 public:
  ReadsFinder(PlannerState& st, const std::vector<ColumnRef>& outer) : st_(st), outer_(outer) {}

  OuterReads Find(const QueryAst& q) {
    OuterReads out;
    if (!Mentions(q)) return out;
    // Naming the tables of the subquery must not renumber the columns of the real plan.
    const auto next_col_id = st_.next_col_id;
    Visit(q);
    st_.next_col_id = next_col_id;
    out.columns.assign(used_.begin(), used_.end());
    out.nested = nested_;
    out.scope = std::move(top_scope_);
    return out;
  }

  // Whether a table expression whose columns are `scope` reads an outer column in this expression.
  bool Reads(const ExprAst& expr, const std::vector<ColumnRef>& scope) {
    scopes_.push_back(scope);
    used_.clear();
    Visit(expr);
    scopes_.pop_back();
    return !used_.empty();
  }

  // Whether one of the common table expressions of `q` reads an outer column.
  bool CtesRead(const QueryAst& q) {
    used_.clear();
    const auto next_col_id = st_.next_col_id;
    const size_t names = PushCtes(q, true);
    ctes_.resize(names);
    st_.next_col_id = next_col_id;
    return !used_.empty();
  }

  // The columns of a FROM clause by name. Types are known for tables and not for subqueries.
  std::vector<ColumnRef> Scope(const TableRefAst* from) {
    if (!from) return {};
    if (from->planned) return from->planned->columns;
    if (from->kind == TableRefKind::Join) {
      const auto type = from->join_type;
      std::vector<ColumnRef> out, right;
      if (type != JoinType::RightSemi && type != JoinType::RightAnti) out = Scope(from->left.get());
      if (type != JoinType::LeftSemi && type != JoinType::LeftAnti) right = Scope(from->right.get());
      std::ranges::move(right, std::back_inserter(out));
      return out;
    }
    std::optional<std::vector<std::string>> names;
    if (from->kind == TableRefKind::Subquery) {
      names = OutputNames(*from->subquery);
    } else if (from->kind == TableRefKind::Table && from->catalog.empty() && from->schema.empty()) {
      for (auto it = ctes_.rbegin(); it != ctes_.rend() && !names; ++it) {
        if (SameName(it->first, from->name)) names = it->second;
      }
    }
    if (!names) return PlanFromClause(st_, from).columns;
    if (!from->column_aliases.empty()) names = from->column_aliases;
    const std::string qualifier = from->alias.empty() ? from->name : from->alias;
    std::vector<ColumnRef> out;
    for (const auto& name : *names) {
      out.push_back({qualifier, detail::FoldAscii(qualifier), name, detail::FoldAscii(name), "", Type::Int64});
    }
    return out;
  }

 private:
  using NamedOutput = std::pair<std::string, std::vector<std::string>>;

  // A cheap test by name alone. Most subqueries read nothing and stop here.
  bool Mentions(const ExprAst& e) const {
    if (e.kind == ExprKind::Column) {
      return e.physical.empty() ? ScopeHas(outer_, e)
                                : std::ranges::find(outer_, e.physical, &ColumnRef::physical) != outer_.end();
    }
    auto any = [&](const auto& list) { return std::ranges::any_of(list, [&](const auto& x) { return Mentions(x); }); };
    return any(e.args) || (e.filter && Mentions(*e.filter)) || (e.subquery && Mentions(*e.subquery)) ||
           (e.window && (any(e.window->partition_by) || any(e.window->order_by)));
  }
  bool Mentions(const OrderAst& o) const { return Mentions(o.expr); }
  bool Mentions(const SelectItemAst& it) const { return Mentions(it.expr); }
  bool Mentions(const NamedWindowAst& w) const {
    return std::ranges::any_of(w.spec.partition_by, [&](const auto& x) { return Mentions(x); }) ||
           std::ranges::any_of(w.spec.order_by, [&](const auto& x) { return Mentions(x); });
  }
  bool Mentions(const std::vector<ExprAst>& list) const {
    return std::ranges::any_of(list, [&](const auto& x) { return Mentions(x); });
  }
  bool Mentions(const TableRefAst& ref) const {
    if (ref.kind == TableRefKind::Join) {
      return Mentions(*ref.left) || Mentions(*ref.right) || (ref.on && Mentions(*ref.on));
    }
    return ref.subquery && Mentions(*ref.subquery);
  }
  bool Mentions(const QueryAst& q) const {
    auto any = [&](const auto& list) { return std::ranges::any_of(list, [&](const auto& x) { return Mentions(x); }); };
    if (any(q.order_by) || std::ranges::any_of(q.ctes, [&](const CteAst& c) { return Mentions(*c.query); })) return true;
    if (const auto* s = std::get_if<SelectAst>(&q.body)) {
      return any(s->items) || any(s->distinct_on) || (s->from && Mentions(*s->from)) || (s->where && Mentions(*s->where)) ||
             any(s->group_by) || any(s->grouping_sets) || (s->having && Mentions(*s->having)) || any(s->windows) ||
             (s->qualify && Mentions(*s->qualify));
    }
    if (const auto* op = std::get_if<SetOpAst>(&q.body)) return Mentions(*op->left) || Mentions(*op->right);
    return any(std::get<ValuesAst>(q.body).rows);
  }

  size_t PushCtes(const QueryAst& q, bool visit) {
    const size_t before = ctes_.size();
    for (const auto& cte : q.ctes) {
      if (visit) Nested([&] { Visit(*cte.query); });
      ctes_.emplace_back(cte.name, cte.column_aliases.empty() ? OutputNames(*cte.query) : cte.column_aliases);
    }
    return before;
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
          if (!c.level && (it.expr.qualifier.empty() ? !c.hidden : SameName(c.qualifier, it.expr.qualifier))) {
            out.push_back(c.name);
          }
        }
      }
    } else if (const auto* op = std::get_if<SetOpAst>(&q.body)) {
      out = OutputNames(*op->left);
    } else {
      const auto& rows = std::get<ValuesAst>(q.body).rows;
      for (size_t i = 0; !rows.empty() && i < rows[0].size(); ++i) out.push_back("col" + std::to_string(i + 1));
    }
    ctes_.resize(before);
    return out;
  }

  template <class F>
  void Nested(F visit) {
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

  void Visit(const SelectAst& s, const std::vector<OrderAst>& order_by) {
    auto scope = Scope(s.from.get());
    if (!depth_) top_scope_ = scope;
    // A plain subquery in FROM does not see its neighbors.
    if (s.from) Nested([&] { VisitTables(*s.from, false); });
    scopes_.push_back(std::move(scope));
    if (s.from) Nested([&] { VisitTables(*s.from, true); });
    for (const auto& it : s.items) Visit(it.expr);
    if (s.where) Visit(*s.where);
    if (s.having) Visit(*s.having);
    if (s.qualify) Visit(*s.qualify);
    for (const auto& w : s.windows) Visit(w.spec);
    // A name on its own in these clauses is a SELECT alias before it is an outer column.
    auto visit_name = [&](const ExprAst& e) {
      const bool alias = e.kind == ExprKind::Column && e.qualifier.empty() && e.physical.empty() &&
                         std::ranges::any_of(s.items, [&](const auto& it) { return SameName(it.alias, e.text); });
      if (!alias) Visit(e);
    };
    for (const auto& e : s.distinct_on) visit_name(e);
    for (const auto& e : s.group_by) visit_name(e);
    for (const auto& set : s.grouping_sets) for (const auto& e : set) visit_name(e);
    for (const auto& o : order_by) visit_name(o.expr);
    scopes_.pop_back();
  }

  void VisitTables(const TableRefAst& ref, bool in_scope) {
    if (ref.kind == TableRefKind::Join) {
      VisitTables(*ref.left, in_scope);
      VisitTables(*ref.right, in_scope);
      if (in_scope && ref.on) Visit(*ref.on);
    } else if (ref.subquery && ref.lateral == in_scope) {
      Visit(*ref.subquery);
    }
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
    if (std::ranges::any_of(scopes_, [&](const auto& scope) { return ScopeHas(scope, e); })) return;
    if (!ScopeHas(outer_, e)) return;
    if (const auto* c = ResolveColumn(outer_, e.qualifier, e.text, e.pos, true)) return Use(c);
    if (!e.qualifier.empty()) {
      if (const auto* c = ResolveColumn(outer_, "", e.qualifier, e.pos, true); c && c->type.id() == TypeId::kStruct) {
        return Use(c);
      }
    }
    (void)ResolveColumn(outer_, e.qualifier, e.text, e.pos);  // ambiguous
  }

  PlannerState& st_;
  const std::vector<ColumnRef>& outer_;
  std::vector<std::vector<ColumnRef>> scopes_;
  std::vector<NamedOutput> ctes_;
  std::vector<ColumnRef> top_scope_;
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

struct KeyColumn {
  std::string outer, inner;  // physical names in the outer relation and in the domain
  Type type;
  bool nullable;
};

struct Domain {
  Relation rel;                 // the outer columns read, under their own names, one level out
  std::vector<KeyColumn> keys;  // identify one of its rows
};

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

// Adds the domain to a FROM clause, on the left of everything that can read it.
class DomainInFrom {
 public:
  DomainInFrom(PlannerState& st, const Domain& domain, const TableRefAst* from)
      : finder_(st, domain.rel.columns), st_(st), domain_(domain), scope_(finder_.Scope(from)) {}

  std::shared_ptr<TableRefAst> Attach(const TableRefAst* from) {
    if (!from) return PlannedTable(domain_.rel, {});
    if (from->kind != TableRefKind::Join) return Before(*from);
    const auto type = from->join_type;
    const bool reads = (from->on && finder_.Reads(*from->on, scope_)) || TablesRead(*from);
    const bool inner = type == JoinType::Inner || type == JoinType::Cross;
    if (!reads && (!inner || !from->using_cols.empty())) return Before(*from);
    if (!inner && type != JoinType::Left && type != JoinType::LeftSemi && type != JoinType::LeftAnti) {
      Fail(from->pos, "a RIGHT or FULL JOIN in a correlated subquery cannot read the outer query",
           ErrorCode::NotImplemented);
    }
    auto out = std::make_shared<TableRefAst>(*from);
    out->left = Attach(from->left.get());
    out->right = Lateral(*from->right);
    return out;
  }

 private:
  bool TablesRead(const TableRefAst& ref) {
    if (ref.kind == TableRefKind::Join) return TablesRead(*ref.left) || TablesRead(*ref.right);
    return ref.subquery && !ReadsFinder(st_, domain_.rel.columns).Find(*ref.subquery).columns.empty();
  }
  std::shared_ptr<TableRefAst> Lateral(const TableRefAst& ref) {
    auto out = std::make_shared<TableRefAst>(ref);
    if (!TablesRead(ref)) return out;
    if (ref.kind == TableRefKind::Join) {
      Fail(ref.pos, "a parenthesized join in a correlated subquery cannot read the outer query",
           ErrorCode::NotImplemented);
    }
    out->lateral = true;
    return out;
  }
  std::shared_ptr<TableRefAst> Before(const TableRefAst& ref) {
    auto out = std::make_shared<TableRefAst>();
    out->kind = TableRefKind::Join;
    out->pos = ref.pos;
    out->join_type = JoinType::Cross;
    out->comma_join = true;
    out->left = PlannedTable(domain_.rel, ref.pos);
    out->right = Lateral(ref);
    return out;
  }

  ReadsFinder finder_;
  PlannerState& st_;
  const Domain& domain_;
  std::vector<ColumnRef> scope_;
};

// Gives each window function in `ast` the domain's keys to partition by. One that refers to a
// named window gets them from that window.
void PartitionWindows(ExprAst& ast, const std::vector<ExprAst>& keys) {
  for (auto& a : ast.args) PartitionWindows(a, keys);
  if (!ast.window || !ast.window->ref_name.empty()) return;
  ast.window = std::make_shared<WindowAst>(*ast.window);
  ast.window->partition_by.insert(ast.window->partition_by.end(), keys.begin(), keys.end());
}

// Keeps the rows of each domain row that LIMIT and OFFSET select.
void LimitRows(PlannerState& st, Rows& rows, const QueryAst& q, std::vector<SortKey> order) {
  const std::string rank = st.FreshCol("__rank");
  Query ranked = rows.rel.query.Window(rows.keys, std::move(order), {RowNumber().Alias(rank)});
  constexpr uint64_t kMax = std::numeric_limits<int64_t>::max();
  const uint64_t offset = std::min(q.offset, kMax);
  if (offset) ranked = ranked.Filter(Col(rank).Greater(Lit(static_cast<int64_t>(offset))));
  if (q.limit && *q.limit < kMax - offset) {
    ranked = ranked.Filter(Col(rank).LessEqual(Lit(static_cast<int64_t>(offset + *q.limit))));
  }
  rows.rel.query = std::move(ranked);
  rows.single = rows.single || (q.limit && *q.limit <= 1);
}

// Splits the output of a planned query into the subquery's own columns, `extra` columns that the
// caller added, and the domain's keys, in that order.
Rows SplitRows(Relation planned, size_t extra, size_t keys, std::vector<ColumnRef>* extra_columns = nullptr) {
  const size_t own = planned.columns.size() - extra - keys;
  std::vector<std::string> names;
  for (size_t i = own + extra; i < planned.columns.size(); ++i) names.push_back(planned.columns[i].physical);
  if (extra_columns) extra_columns->assign(planned.columns.begin() + own, planned.columns.begin() + own + extra);
  planned.columns.erase(planned.columns.begin() + own, planned.columns.end());
  return {{std::move(planned.query), std::move(planned.columns)}, std::move(names)};
}

SelectItemAst Item(ExprAst expr, std::string alias) {
  SelectItemAst out;
  out.expr = std::move(expr);
  out.alias = std::move(alias);
  return out;
}

QueryAst SelectQuery(SelectAst select) {
  QueryAst out;
  out.pos = select.pos;
  out.body = std::move(select);
  return out;
}

// The output column that an ORDER BY item names by position or alias.
std::optional<size_t> OutputColumn(const ExprAst& expr, const std::vector<ColumnRef>& columns, bool by_name) {
  if (expr.kind == ExprKind::Number && !expr.flag) {
    const int64_t position = ParseSqlInt64(expr.text, expr.pos);
    if (position < 1 || static_cast<size_t>(position) > columns.size()) {
      Fail(expr.pos, "ORDER BY position " + expr.text + " is out of range");
    }
    return static_cast<size_t>(position - 1);
  }
  if (!by_name || expr.kind != ExprKind::Column) return std::nullopt;
  const auto* c = ResolveColumn(columns, expr.qualifier, expr.text, expr.pos);
  return static_cast<size_t>(c - columns.data());
}

Rows PlanSelectRows(PlannerState& st, const SelectAst& sel, const QueryAst& q, const Domain& domain,
                    std::shared_ptr<TableRefAst> from) {
  std::vector<ExprAst> keys;
  for (const auto& k : domain.keys) keys.push_back(PhysicalColumn(k.inner, sel.pos));
  SelectAst s = sel;
  s.from = std::move(from);
  for (auto& it : s.items) PartitionWindows(it.expr, keys);
  if (s.qualify) PartitionWindows(*s.qualify, keys);
  for (auto& w : s.windows) {
    if (w.spec.ref_name.empty()) w.spec.partition_by.insert(w.spec.partition_by.end(), keys.begin(), keys.end());
  }
  if (!s.group_by.empty()) {
    // Every column of the domain, so that the SELECT list can read the ones that are not keys too.
    for (const auto& c : domain.rel.columns) {
      if (!c.type.is_nested()) s.group_by.push_back(PhysicalColumn(c.physical, sel.pos));
    }
  }
  if (!s.distinct_on.empty()) s.distinct_on.insert(s.distinct_on.end(), keys.begin(), keys.end());

  // LIMIT needs its order after the query is planned. An ORDER BY item that is not an output
  // column becomes an extra one.
  auto has_alias = [&](const ExprAst& e) {
    return e.kind == ExprKind::Column && e.qualifier.empty() && e.physical.empty() &&
           std::ranges::any_of(sel.items, [&](const auto& it) { return !it.alias.empty() && SameName(it.alias, e.text); });
  };
  std::vector<std::optional<size_t>> extra(q.order_by.size()), selected(q.order_by.size());
  size_t extras = 0;
  const bool star = std::ranges::any_of(sel.items, [](const auto& it) { return it.expr.kind == ExprKind::Star; });
  for (size_t i = 0; i < q.order_by.size(); ++i) {
    ExprAst e = q.order_by[i].expr;
    if ((e.kind == ExprKind::Number && !e.flag) || has_alias(e)) continue;
    if (sel.distinct) {
      if (e.kind == ExprKind::Column) continue;
      const auto same = std::ranges::find_if(sel.items, [&](const auto& it) { return AstStructurallyEqual(it.expr, e); });
      if (star || same == sel.items.end()) {
        Fail(e.pos, "ORDER BY of a SELECT DISTINCT must name a column that it selects");
      }
      selected[i] = static_cast<size_t>(same - sel.items.begin());
      continue;
    }
    PartitionWindows(e, keys);
    extra[i] = extras++;
    s.items.push_back(Item(std::move(e), st.FreshCol("__ok")));
  }
  for (const auto& k : keys) s.items.push_back(Item(k, st.FreshCol("__dk")));

  QueryAst query = SelectQuery(std::move(s));
  if (!sel.distinct_on.empty()) query.order_by = q.order_by;  // decides which row each key keeps
  std::vector<ColumnRef> order_columns;
  Rows rows = SplitRows(PlanQuery(st, query), extras, keys.size(), &order_columns);
  rows.single = !sel.from;
  std::vector<SortKey> order;
  for (size_t i = 0; i < q.order_by.size(); ++i) {
    const auto& o = q.order_by[i];
    const auto column = selected[i] ? selected[i] : OutputColumn(o.expr, rows.rel.columns, !extra[i]);
    order.push_back({column ? rows.rel.columns[*column].physical : order_columns[*extra[i]].physical, o.descending,
                     o.nulls_first});
  }
  if (q.limit || q.offset) LimitRows(st, rows, q, std::move(order));
  return rows;
}

// Replaces each aggregate call in `ast` by a column and collects the calls.
void TakeAggregates(PlannerState& st, ExprAst& ast, std::vector<SelectItemAst>& calls) {
  if (IsAggregateCall(ast)) {
    auto found = std::ranges::find_if(calls, [&](const auto& c) { return AstStructurallyEqual(c.expr, ast); });
    if (found == calls.end()) found = calls.insert(calls.end(), Item(ast, st.FreshCol("__da")));
    ast = PhysicalColumn(found->alias, ast.pos);
    return;
  }
  if (ast.window) {
    Fail(ast.pos, "a window function over an ungrouped aggregate in a correlated subquery is not supported",
         ErrorCode::NotImplemented);
  }
  for (auto& a : ast.args) TakeAggregates(st, a, calls);
}

// Every column that `ast` reads by name, outside subqueries.
void NamedColumns(const ExprAst& ast, std::vector<const ExprAst*>& out) {
  if (ast.kind == ExprKind::Column && ast.physical.empty()) out.push_back(&ast);
  for (const auto& a : ast.args) NamedColumns(a, out);
  if (ast.filter) NamedColumns(*ast.filter, out);
}

// An aggregate without GROUP BY has one row even if it has no input, so a row of the domain
// without a group must still get one: grouped by the domain, then joined to it.
Rows PlanAggregateRows(PlannerState& st, const SelectAst& sel, const QueryAst& q, const Domain& domain,
                       std::shared_ptr<TableRefAst> from) {
  if (sel.qualify || !sel.windows.empty()) {
    Fail(sel.pos, "a window function over an ungrouped aggregate in a correlated subquery is not supported",
         ErrorCode::NotImplemented);
  }
  // ORDER BY and DISTINCT cannot change one row, but their names must be right.
  std::vector<ExprAst> outputs;
  for (const auto& it : sel.items) outputs.push_back(it.expr);
  std::vector<ExprAst> having = sel.having ? Conjuncts(*sel.having) : std::vector<ExprAst>{};
  std::vector<SelectItemAst> calls;
  for (auto& e : outputs) TakeAggregates(st, e, calls);
  for (auto& e : having) TakeAggregates(st, e, calls);

  const auto inner = ReadsFinder(st, domain.rel.columns).Scope(sel.from.get());
  auto check_grouped = [&](const ExprAst& e) {
    std::vector<const ExprAst*> names;
    NamedColumns(e, names);
    for (const auto* n : names) {
      if (ScopeHas(inner, *n)) {
        Fail(n->pos, "column '" + (n->qualifier.empty() ? n->text : n->qualifier + "." + n->text) +
                         "' must appear in the GROUP BY clause or be used in an aggregate function");
      }
    }
  };
  for (const auto& e : outputs) check_grouped(e);
  for (const auto& e : having) check_grouped(e);
  for (const auto& call : calls) {
    std::vector<const ExprAst*> names;
    for (const auto& a : call.expr.args) NamedColumns(a, names);
    if (!names.empty() && std::ranges::none_of(names, [&](const auto* n) { return ScopeHas(inner, *n); }) &&
        std::ranges::any_of(names, [&](const auto* n) { return ScopeHas(domain.rel.columns, *n); })) {
      Fail(call.expr.pos, "an aggregate that reads only columns of the outer query belongs to the outer query, "
                          "which is not supported");
    }
  }

  SelectAst s;
  s.pos = sel.pos;
  s.from = std::move(from);
  s.where = sel.where;
  s.items = calls;
  if (s.items.empty()) {
    ExprAst count;
    count.kind = ExprKind::Call;
    count.pos = sel.pos;
    count.text = "count";
    count.args.resize(1);
    count.args[0].kind = ExprKind::Star;
    s.items.push_back(Item(std::move(count), st.FreshCol("__da")));
  }
  const size_t aggregates = s.items.size();
  for (const auto& c : domain.rel.columns) {
    if (!c.type.is_nested()) s.group_by.push_back(PhysicalColumn(c.physical, sel.pos));
  }
  for (const auto& k : domain.keys) s.items.push_back(Item(PhysicalColumn(k.inner, sel.pos), st.FreshCol("__dk")));
  const Rows groups = SplitRows(PlanQuery(st, SelectQuery(std::move(s))), 0, domain.keys.size());

  Relation rel = domain.rel;
  std::vector<std::string> inner_keys;
  for (const auto& k : domain.keys) inner_keys.push_back(k.inner);
  const auto left = AddColumns(st, rel.query, JoinKeys(domain.keys, inner_keys));
  Query right = groups.rel.query;
  const auto right_keys = AddColumns(st, right, JoinKeys(domain.keys, groups.keys));
  rel.query = rel.query.Join(right, left, right_keys, JoinType::Left);
  std::vector<Expr> proj;
  for (const auto& c : rel.columns) proj.push_back(Col(c.physical));
  for (size_t i = 0; i < aggregates && i < calls.size(); ++i) {
    ColumnRef c = groups.rel.columns[i];
    const bool counts = AggregateOfNoRowsIsZero(calls[i].expr);
    proj.push_back(counts ? Coalesce({Col(c.physical), Lit(int64_t{0})}).Alias(calls[i].alias)
                          : Col(c.physical).Alias(calls[i].alias));
    c.physical = calls[i].alias;
    c.hidden = true;
    rel.columns.push_back(std::move(c));
  }
  rel.query = rel.query.Select(std::move(proj));
  if (!having.empty()) ApplyConjuncts(st, rel, std::move(having));

  std::vector<Expr> output;
  std::vector<ColumnRef> columns;
  std::vector<std::string> keys;
  for (auto& e : outputs) e = DecorrelateScalarSubqueries(st, rel, e);
  for (size_t i = 0; i < outputs.size(); ++i) {
    auto value = BindExpr(st, outputs[i], rel.columns);
    const bool untyped = value.is_untyped_null;
    std::vector<size_t> params;
    if (untyped) {
      CollectUntypedParams(value, params);
      value = DefaultUntypedNull(st, std::move(value), Type::Int32);
    }
    const std::string physical = st.FreshCol("__do");
    const auto& it = sel.items[i];
    const std::string name = it.alias.empty() ? ExprDefaultName(it.expr, inner) : it.alias;
    output.push_back(std::move(value.expr).Alias(physical));
    columns.push_back({"", "", name, detail::FoldAscii(name), physical, value.type, true, false, untyped,
                       std::move(params)});
  }
  for (const auto& k : domain.keys) {
    keys.push_back(st.FreshCol("__dk"));
    output.push_back(Col(k.inner).Alias(keys.back()));
  }
  Query rows = rel.query.Select(std::move(output));
  if (q.offset || (q.limit && !*q.limit)) rows = rows.Filter(Lit(false));
  return {{std::move(rows), std::move(columns)}, std::move(keys), true};
}

// `SELECT *` from planned rows and their keys, to use as one side of a set operation.
std::shared_ptr<QueryAst> RowsQuery(Rows rows, Position pos) {
  for (const auto& key : rows.keys) {
    const auto& fields = rows.rel.query.schema().fields;
    auto c = HiddenColumn(key, std::ranges::find(fields, key, &Field::name)->type, true);
    c.hidden = false;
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
  if (left.rel.columns.size() != right.rel.columns.size()) {
    Fail(op.pos, "set operation inputs must have the same number of columns (" +
                     std::to_string(left.rel.columns.size()) + " vs " + std::to_string(right.rel.columns.size()) + ")");
  }
  SetOpAst both = op;
  both.left = RowsQuery(std::move(left), op.pos);
  both.right = RowsQuery(std::move(right), op.pos);
  QueryAst query;
  query.pos = q.pos;
  query.body = std::move(both);
  Rows rows = SplitRows(PlanQuery(st, query), 0, domain.keys.size());
  std::vector<SortKey> order;
  for (const auto& o : q.order_by) {
    const auto column = OutputColumn(o.expr, rows.rel.columns, true);
    if (!column) Fail(o.expr.pos, "ORDER BY of a set operation must name an output column");
    order.push_back({rows.rel.columns[*column].physical, o.descending, o.nulls_first});
  }
  if (q.limit || q.offset) LimitRows(st, rows, q, std::move(order));
  return rows;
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
  const auto& sel = std::get<SelectAst>(q.body);
  if (!sel.grouping_sets.empty()) {
    Fail(sel.pos, "GROUPING SETS, ROLLUP and CUBE are not supported in a correlated subquery", ErrorCode::NotImplemented);
  }
  bool aggregate = sel.having.has_value() || (sel.qualify && ContainsAggregate(*sel.qualify));
  for (const auto& it : sel.items) aggregate = aggregate || ContainsAggregate(it.expr);
  for (const auto& e : sel.distinct_on) aggregate = aggregate || ContainsAggregate(e);
  for (const auto& w : sel.windows) {
    for (const auto& e : w.spec.partition_by) aggregate = aggregate || ContainsAggregate(e);
    for (const auto& o : w.spec.order_by) aggregate = aggregate || ContainsAggregate(o.expr);
  }
  for (const auto& o : q.order_by) aggregate = aggregate || ContainsAggregate(o.expr);
  auto from = DomainInFrom(st, domain, sel.from.get()).Attach(sel.from.get());
  return aggregate && sel.group_by.empty() && !sel.group_by_all
             ? PlanAggregateRows(st, sel, q, domain, std::move(from))
             : PlanSelectRows(st, sel, q, domain, std::move(from));
}

}  // namespace

void KeepOuterRows(Relation& rel) {
  if (!rel.added || !SameQuery(rel.query, rel.added->after)) rel.added = {rel.query, rel.query};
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
  // The names of the subquery's output can be those of the outer rows.
  std::vector<ColumnRef> inner;
  std::vector<Expr> proj;
  SelectAst s;
  s.pos = sub.pos;
  for (auto& c : rows.rel.columns) {
    const std::string physical = st.FreshCol("__do");
    proj.push_back(Col(c.physical).Alias(physical));
    c.physical = physical;
    s.items.push_back(Item(PhysicalColumn(physical, sub.pos), c.name));
    inner.push_back(std::move(c));
  }
  for (size_t i = 0; i < out.inner_keys.size(); ++i) {
    proj.push_back(Col(out.inner_keys[i]));
    const auto& outer_key = outer.columns[outer.columns.size() - out.inner_keys.size() + i];
    inner.push_back(HiddenColumn(out.inner_keys[i], outer_key.type, false));
    ExprAst equal;
    equal.kind = ExprKind::Binary;
    equal.pos = sub.pos;
    equal.text = "=";
    equal.args = {PhysicalColumn(out.inner_keys[i], sub.pos), PhysicalColumn(out.outer_keys[i], sub.pos)};
    if (!s.where) {
      s.where = std::move(equal);
      continue;
    }
    ExprAst both;
    both.kind = ExprKind::Binary;
    both.pos = sub.pos;
    both.text = "and";
    both.args = {std::move(*s.where), std::move(equal)};
    s.where = std::move(both);
  }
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

Relation PlanLateralJoin(PlannerState& st, const TableRefAst& join, std::vector<ExprAst> preds) {
  const auto type = join.join_type;
  if (type != JoinType::Inner && type != JoinType::Cross && type != JoinType::Left) {
    Fail(join.pos, "a LATERAL join must be INNER or LEFT");
  }
  if (!join.using_cols.empty()) Fail(join.pos, "a LATERAL join with USING is not supported", ErrorCode::NotImplemented);
  // A condition on the left tables alone removes rows before the subquery is planned for them.
  const auto left_names = ReadsFinder(st, {}).Scope(join.left.get());
  std::vector<ExprAst> below, above;
  for (auto& p : preds) {
    std::vector<const ExprAst*> names;
    NamedColumns(p, names);
    const bool left_only = !ContainsSubquery(p) && !names.empty() &&
                           std::ranges::all_of(names, [&](const auto* n) { return ScopeHas(left_names, *n); });
    (left_only ? below : above).push_back(std::move(p));
  }
  Relation left = PlanFromWithPredicates(st, *join.left, below);
  const auto reads = FindOuterReads(st, *join.right->subquery, left.columns);
  if (reads.columns.empty()) {
    TableRefAst plain = join;
    plain.left = PlannedTable(std::move(left), join.pos);
    plain.right = std::make_shared<TableRefAst>(*join.right);
    plain.right->lateral = false;
    return PlanFromWithPredicates(st, plain, std::move(above));
  }

  std::vector<ColumnRef> columns = left.columns;
  const Domain domain = MakeDomain(st, left, reads.columns);
  Rows rows = PlanRows(st, *join.right->subquery, domain);
  const auto left_keys = OuterKeys(st, left, domain);
  const auto right_keys = AddColumns(st, rows.rel.query, JoinKeys(domain.keys, rows.keys));
  const auto& aliases = join.right->column_aliases;
  if (!aliases.empty() && aliases.size() != rows.rel.columns.size()) {
    Fail(join.right->pos, "column alias list has " + std::to_string(aliases.size()) + " names, expected " +
                              std::to_string(rows.rel.columns.size()));
  }
  std::vector<Expr> proj;
  for (size_t i = 0; i < rows.rel.columns.size(); ++i) {
    ColumnRef c = rows.rel.columns[i];
    const std::string physical = st.FreshCol("__c");
    proj.push_back(Col(c.physical).Alias(physical));
    c.physical = physical;
    c.qualifier = join.right->alias;
    c.folded_qualifier = detail::FoldAscii(c.qualifier);
    if (!aliases.empty()) c.name = aliases[i];
    c.folded_name = detail::FoldAscii(c.name);
    c.nullable = c.nullable || type == JoinType::Left;
    columns.push_back(std::move(c));
  }
  for (const auto& k : right_keys) proj.push_back(Col(k));
  const Query right = rows.rel.query.Select(std::move(proj));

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
  const Query joined = flip ? right.Join(left.query, right_keys, left_keys, FlipJoinType(join_type), condition)
                            : left.query.Join(right, left_keys, right_keys, join_type, condition);
  std::vector<Expr> clean;
  for (const auto& c : columns) clean.push_back(Col(c.physical));
  Relation out{joined.Select(std::move(clean)), std::move(columns)};
  // A name that both sides have is ambiguous, also in a condition that ran below the join.
  for (const auto& p : below) (void)BindExpr(st, p, out.columns, nullptr, nullptr, Type::Boolean);
  ApplyConjuncts(st, out, std::move(above));
  return out;
}

}  // namespace quixote::sql
