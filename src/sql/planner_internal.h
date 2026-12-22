// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "sql/ast.h"
#include "sql/catalog.h"
#include "sql/types.h"

namespace quixote::detail {
class ScanPlan;
}

namespace quixote::sql {

constexpr size_t kMaxExpansionDepth = 32;

struct ColumnRef {
  std::string qualifier;         // display table/alias name
  std::string folded_qualifier;  // ASCII lowercase qualifier
  std::string name;              // display column name
  std::string folded_name;       // ASCII lowercase column name
  std::string physical;          // unique physical column name in Query ("__cN")
  Type type = Type::Int64;
  bool nullable = true;
  bool hidden = false;           // hidden from SELECT * (e.g. synthetic dummy col or USING duplicate)
  bool untyped_null = false;     // bare NULL select item; set operations give it the other arm's type
  // Parameter indices flowing through an unconstrained untyped-null column during inference.
  std::vector<size_t> untyped_params;
  bool renamed = false;          // repeats an earlier output name, so `name` has a suffix
  // For a column that JOIN ... USING merged: the physical names of the columns behind it,
  // which stay in the relation, hidden.
  std::vector<std::string> merged_from;
  // How many queries out the column comes from. A name means the column of the nearest query
  // that has one, and `*` only those of the query itself.
  uint32_t level = 0;
};

// A declared primary key of one table reference, by physical column name: rows
// that agree on `key` agree on every column in `determined`.
struct KeyDependency {
  std::vector<std::string> key, determined;
  // No two rows of the relation share `key`. A join that can repeat the table's
  // rows clears it; `determined` still holds then. The planner relies on it, so
  // whatever is applied to a relation that keeps its keys must not repeat a row:
  // a filter, a semi or anti join, and a join to a subquery that has one row, or
  // one row for each value of the join's keys.
  bool unique = true;
};

struct KeyJoin;
struct OuterJoin;
struct SourceRead;
struct GroupedKeys;
struct GroupFilter;

struct Relation {
  Query query;
  std::vector<ColumnRef> columns;
  // What the declared keys of the tables under this relation say about its rows,
  // and the pairs of columns an inner join made equal on every row. A filter or
  // a join that only removes or repeats rows leaves both true, and a computed
  // column gets a new physical name, so neither can come to describe it. A
  // relation built another way, such as from a query's output, starts empty.
  std::vector<KeyDependency> keys;
  std::vector<std::pair<std::string, std::string>> equal;
  // The inner join that produced `query`, when it looked each row of one input
  // up by a key of the other. Whoever reads it must check `query` is still that
  // join's output: a filter or a column added afterwards is not part of it.
  std::shared_ptr<const KeyJoin> key_join;
  // A left or right equijoin whose preserved input has a declared key.
  std::shared_ptr<const OuterJoin> outer_join;
  // The table or registered query this relation reads, when it was built by
  // reading one. Use `ReadsWholeSource` to ask whether it is still only that.
  std::shared_ptr<const SourceRead> source;
  // A query returning its grouping key, or a relation filtered by IN
  // over such a query. Keep the groups available for a later GROUP BY.
  std::shared_ptr<const GroupedKeys> grouped_keys;
  std::shared_ptr<const GroupFilter> group_filter;
  // Subqueries in an expression add columns to these rows one after another. While `query` is
  // still `after`, `before` has the same rows without those columns, so that the next subquery
  // can read its outer columns there and not from all the joins before it.
  struct AddedColumns { Query before, after; };
  std::optional<AddedColumns> added;
};

// One read of a catalog object: `query` gives every row of it once, with its
// columns in schema order. Two reads of one `object` in a statement give the
// same rows.
struct SourceRead {
  uint64_t object;
  Query query;
};

// A positive IN filter. If its groups supply the outer aggregates, the
// inner join to them can replace this semi join.
struct GroupFilter {
  std::string probe;
  std::shared_ptr<const GroupedKeys> keys;
  Query before, after;
};

// An inner join on plain column equalities alone, in which every row of `fact`
// met at most one row of `dim`: the columns of `dim` in `on` hold a key of
// `dim` that no two of its rows share. `on` pairs a column of `fact` with the
// column of `dim` it equals.
struct KeyJoin {
  Relation fact, dim;
  std::vector<std::pair<std::string, std::string>> on;
  Query joined;
};

struct BoundVal {
  Expr expr;
  Type type = Type::Int64;
  bool is_untyped_null = false;
  const ExprAst* literal_ast = nullptr;
  // Parameter indices whose types remain unconstrained through a compound
  // untyped-null expression (e.g. COALESCE($1, NULL)) during type inference.
  std::vector<size_t> untyped_params;
  // True when this value depends on an unbound parameter placeholder during inference
  // (so constant folding must not substitute placeholder NULLs).
  bool has_param = false;
};

struct CteEntry {
  std::string folded_name;
  Query query;
  std::vector<std::string> output_names;  // display column names
  std::vector<bool> untyped_nulls;        // bare NULL columns (see ColumnRef::untyped_null)
  std::vector<std::vector<size_t>> untyped_param_lists;
};

struct AggBinding {
  std::string key_sig;     // structural key for deduplicating identical aggregates
  std::string physical;    // "__aggN"
  Expr agg_expr;           // pure Quixote aggregate expression (already aliased to physical)
  Type result_type = Type::Int64;
  bool is_count = false;   // true for COUNT(*) / COUNT(x) / COUNT(DISTINCT x) -> 0 on empty group
  bool untyped_null = false;
  std::vector<size_t> untyped_params;
};

struct WindowBinding {
  ExprAst key_ast;         // structural key for deduplicating identical window calls
  std::string physical;    // "__winN"
  Expr win_expr;           // pure Quixote window expression (already aliased to physical)
  Type result_type = Type::Int64;
  std::shared_ptr<WindowAst> spec;
  bool untyped_null = false;
};

struct GroupEnv {
  // Maps normalized AST key of a GROUP BY expression to its physical column & type.
  struct GroupKeyEntry {
    const ExprAst* ast = nullptr;
    std::string physical;
    Type type = Type::Int64;
    bool untyped_null = false;
    std::vector<size_t> untyped_params;
  };
  std::vector<GroupKeyEntry> keys;
  std::vector<AggBinding> aggs;
  bool active = false;          // true when binding post-aggregate expressions (HAVING / SELECT / ORDER BY)
  bool collect_aggs = false;    // true during aggregate extraction pass
  bool allow_bare_cols = false; // false inside post-agg expressions unless matched to a group key
};

struct OuterContext {
  const std::vector<ColumnRef>* outer_cols = nullptr;
  const OuterContext* parent = nullptr;
  std::set<std::string> used_outer_physicals;  // physical columns of immediate outer referenced
};

struct PlannerState {
  const Session& session;
  const std::map<std::string, Query>& per_call_tables;
  const std::vector<BoundParam>& params;
  // Every catalog lookup in one statement reads this snapshot, so a concurrent
  // registration cannot make one reference see two versions of a name.
  detail::CatalogSnapshot catalog = detail::CatalogAccess::Get(session)->Snapshot();
  const TableResolver* table_resolver = nullptr;
  // The scans this statement has opened, by format and paths. Opening a file parses its
  // footer, so later references reuse the immutable scan and its version of the file.
  // Only the queries own a scan: this state outlives planning in CREATE TABLE AS, COPY,
  // INSERT, UPDATE and DELETE, which must not hold a file that the plan does not read.
  std::map<std::pair<std::string, std::vector<std::string>>, std::weak_ptr<detail::ScanPlan>> file_scans;
  uint64_t next_col_id = 0;
  std::vector<std::vector<CteEntry>> cte_stack;
  std::set<std::string> active_views;
  size_t expansion_depth = 0;
  bool in_persistent_view = false;
  bool allow_temp_in_view = true;
  // The table an UPDATE or DELETE rewrites, at the version it read; a TableRefAst with
  // rewrite_source set reads it.
  std::optional<Query> rewrite_source;
  // INSERT ... VALUES: this VALUES list binds each value with its column's type, as CAST
  // would, so an untyped NULL or a string converts directly.
  const ValuesAst* insert_values = nullptr;
  std::vector<Type> insert_value_types;
  // Optional parameter type inference sink (non-null only during InferParameterTypes).
  // Records every distinct candidate constraint type seen for each parameter in encounter order.
  std::vector<std::vector<Type>>* inferred_params = nullptr;
  // Already-bound parameters supplied during partial inference (e.g. non-null columns
  // alongside Arrow NULL columns in ADBC, so bound read_parquet(?) paths can resolve schemas).
  const std::vector<std::optional<BoundParam>>* known_params = nullptr;
  // Placeholder type substituted for unconstrained untyped NULLs during inference.
  // PlanForTypes probes a second placeholder type to distinguish real Int32 constraints
  // from placeholder artifacts across arbitrary expressions and composite types.
  Type placeholder_type = Type::Int32;
  // INSERT destination column types (Tier 2, applied after Tier 1 constraints and before
  // Tier 3 generic defaults).
  std::vector<std::optional<Type>> inferred_insert_types;
  // Generic fallback types (Tier 3, e.g. from IS NULL or bare SELECT items).
  std::vector<std::optional<Type>> inferred_param_defaults;
  // Monotonic counter incremented whenever an unbound parameter (or an untyped-null
  // column/key/aggregate flowing from one) is bound during inference.
  uint64_t param_refs_seen = 0;
  // Uncorrelated IN subqueries planned during join-region pushdown checks that were
  // deferred (not selective or throwing probe cast) so DecorrelateInSubquery reuses them.
  std::vector<std::pair<const QueryAst*, Relation>> cached_uncorr_in;
  // Wall-clock UTC instant captured once per statement so current_date, today(),
  // current_timestamp, and now() return one consistent value across the whole statement.
  int64_t statement_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();

  std::chrono::sys_days StatementDate() const {
    constexpr int64_t kDayUs = 86400LL * 1000000LL;
    const int64_t days = statement_time_us / kDayUs - (statement_time_us % kDayUs < 0);
    return std::chrono::sys_days{std::chrono::days{days}};
  }

  std::string FreshCol(std::string_view prefix = "__c") {
    return std::string(prefix) + std::to_string(next_col_id++);
  }
};

// Shared helper functions across planner.cc and decorrelate.cc:
Table MakeDummyOneRowTable();
Table MakeUtf8Table(std::vector<std::string> col_names, std::vector<std::vector<std::string>> rows);
Query RenameToFresh(PlannerState& st, const Query& q, std::string qualifier,
                    std::vector<ColumnRef>& out_cols,
                    const std::vector<std::string>* override_names = nullptr);

const ColumnRef* ResolveColumn(const std::vector<ColumnRef>& cols, std::string_view qualifier,
                               std::string_view name, Position pos, bool allow_missing = false);
// The column that a reference names in `cols`, by its name or as a field of a struct column named
// by the qualifier. The nearest query that has either decides. Null if there is none, or several.
struct NamedColumn {
  const ColumnRef* column = nullptr;
  bool field = false;
};
NamedColumn FindColumn(const std::vector<ColumnRef>& cols, const ExprAst& ast);
// True when a reference names something in `cols`: any column with that name (even an
// ambiguous one) or, for qualifier.name, a struct column named by the qualifier. Such a
// reference belongs to that scope; an ambiguous one is reported when it is bound there.
bool ScopeHas(const std::vector<ColumnRef>& cols, const ExprAst& ast);

// AST structural inspection helpers:
bool IsAggregateCall(const ExprAst& ast);  // the call itself, not its arguments, and not one with OVER
bool ContainsAggregate(const ExprAst& ast);
bool ContainsWindow(const ExprAst& ast);
bool ContainsSubquery(const ExprAst& ast);
bool AstStructurallyEqual(const ExprAst& a, const ExprAst& b);
std::string ExprDefaultName(const ExprAst& ast, const std::vector<ColumnRef>& cols);
// Replaces each star with the columns it selects, after EXCLUDE and REPLACE.
std::vector<SelectItemAst> ExpandSelectStars(const std::vector<SelectItemAst>& items,
                                             const std::vector<ColumnRef>& cols);

// Split top-level AND conjuncts / OR disjuncts into flat lists.
void SplitConjuncts(const ExprAst& ast, std::vector<const ExprAst*>& out);
void SplitDisjuncts(const ExprAst& ast, std::vector<const ExprAst*>& out);
// Check which physical columns / outer references an AST touches.
bool ReferencesOuter(const ExprAst& ast, const std::vector<ColumnRef>& inner_cols,
                     const std::vector<ColumnRef>& outer_cols);
bool ReferencesInner(const ExprAst& ast, const std::vector<ColumnRef>& inner_cols);
void CollectLeafDeps(const ExprAst& ast, const std::vector<Relation>& leaves, std::set<size_t>& deps);
Relation ExecuteInnerJoinPair(PlannerState& st, Relation left, Relation right,
                              const std::vector<std::pair<ExprAst, ExprAst>>& eqs,
                              const std::vector<ExprAst>& residuals);
bool IsSubqueryCorrelated(PlannerState& st, const QueryAst& sub, const std::vector<ColumnRef>& outer_cols);
bool TryApplyUncorrelatedPositiveIn(PlannerState& st, Relation& rel, const ExprAst& probe_ast,
                                    Relation& inner, Position pos);

// Names that only the SELECT list defines (implemented in select_names.cc). `input` is what
// FROM provides. An input column wins over an alias of the same name; HAVING takes a group
// key first, then an alias. An alias wins over a column of an outer query, except in QUALIFY.
// Aliases inside nested subqueries are not resolved.
void ResolveItemAliases(std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input);
void ResolveAliases(ExprAst& expr, const std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input);
void ResolveQualifyAliases(ExprAst& qualify, const std::vector<SelectItemAst>& items,
                           const std::vector<ColumnRef>& input);
void ResolveHavingAliases(ExprAst& having, const std::vector<SelectItemAst>& items,
                          const std::vector<ColumnRef>& input, const std::vector<ExprAst>& group_keys);
ExprAst ResolveWhereAliases(const SelectAst& sel, const std::vector<ColumnRef>& input);
// All of them but QUALIFY at once for a correlated subquery, whose names must be settled before
// the remaining ones are looked up in the outer query.
SelectAst ResolveSubqueryAliases(const SelectAst& sel, const std::vector<ColumnRef>& input);
// ORDER BY ALL as one ordinal for each output column.
std::vector<OrderAst> ExpandOrderByAll(const std::vector<OrderAst>& order_by, size_t outputs);

// Decorrelator & Expression Binder (implemented in decorrelate.cc):
BoundVal BindExpr(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                  GroupEnv* group_env = nullptr,
                  std::vector<WindowBinding>* windows = nullptr,
                  std::optional<Type> expected_type = std::nullopt);
BoundVal DefaultUntypedNull(PlannerState& st, BoundVal val, Type fallback);
bool IsPureUntypedNullExpr(const Expr& expr);
void AppendUniqueParam(std::vector<size_t>& out, size_t idx);
void CollectUntypedParams(const BoundVal& val, std::vector<size_t>& out);
void RecordParamTypeIndices(PlannerState& st, const std::vector<size_t>& indices, Type target);

// Decorrelates subqueries in top-level WHERE/HAVING predicates and scalar subqueries in expressions.
// Returns rewritten ExprAst with subqueries replaced by physical columns added to `rel`.
ExprAst DecorrelatePredicate(PlannerState& st, Relation& rel, const ExprAst& pred,
                             bool is_top_level_filter);
ExprAst DecorrelateScalarSubqueries(PlannerState& st, Relation& rel, const ExprAst& expr);

// Whether two handles are one node of a plan, not merely equal plans.
bool SameQuery(const Query& a, const Query& b);
// Whether `rel` is still every row of its source and nothing more: no filter,
// join or added column has been applied since it was read.
bool ReadsWholeSource(const Relation& rel);

// The outer relation holds the subquery's rows after one extra key lookup.
// Names map each inner column to its outer copy. Keys are the columns of
// those rows used to look up the extra input.
struct LookupInput {
  std::map<std::string, std::string> names;
  std::set<std::string> keys;
};
std::optional<LookupInput> MatchLookupInput(const Relation& inner, const Relation& outer, const GroupEnv& group);

// Query planner (implemented in planner.cc):
Relation PlanQuery(PlannerState& st, const QueryAst& ast, const Relation* aggregate_parent = nullptr);
Relation PlanFromClause(PlannerState& st, const TableRefAst* from);
Relation PlanFromWithPredicates(PlannerState& st, const TableRefAst& from, std::vector<ExprAst> preds);
void ApplyConjuncts(PlannerState& st, Relation& rel, std::vector<ExprAst> preds);
std::vector<ExprAst> Conjuncts(const ExprAst& pred);

// The common table expressions of a query, in scope until this object goes.
class CteScope {
 public:
  CteScope(PlannerState& st, const std::vector<CteAst>& ctes);
  ~CteScope();
  CteScope(const CteScope&) = delete;
  CteScope& operator=(const CteScope&) = delete;

 private:
  PlannerState& st_;
  bool pushed_ = false;
};

// Correlated subqueries that equality joins cannot answer (implemented in unnest.cc).
//
// The columns of an outer query that a subquery reads. `nested` is set when it reads one outside
// its own WHERE, SELECT, HAVING and ORDER BY: in FROM, in a subquery of its own or in one side of
// a set operation. `scope` names the columns of its own FROM, without their types.
struct OuterReads {
  std::vector<size_t> columns;  // indices, in ascending order
  bool nested = false;
  std::vector<ColumnRef> scope;
};
OuterReads FindOuterReads(PlannerState& st, const QueryAst& sub, const std::vector<ColumnRef>& outer);

// The distinct combinations of outer columns that a subquery is planned for.
struct KeyColumn {
  std::string outer, inner;  // physical names in the outer relation and in the domain
  Type type;
  bool nullable;
};
struct Domain {
  Relation rel;                 // the outer columns read, under their own names, one level out
  std::vector<KeyColumn> keys;  // identify one of its rows
};
// Rows of a subquery for each row of a domain, which is one of the tables in its FROM.
struct DomainRows {
  const Domain& domain;
  std::vector<std::string> keys;  // the columns that hold the domain's keys, in the stage planned last
  bool single = false;            // at most one row for each row of the domain
};
Relation PlanSelectForDomain(PlannerState& st, const SelectAst& sel, const QueryAst& q, DomainRows& rows);
// What planning a SELECT for a domain adds, each after the names of the SELECT are resolved:
// every window function works on the rows of one domain row,
void PartitionByDomain(ExprAst& ast, const Domain& domain);
// an aggregate that reads only outer columns is not one of this query,
void RejectOuterAggregates(const ExprAst& ast, const std::vector<ColumnRef>& cols);
// a subquery reads only grouped columns of `before`, the columns before grouping,
void CheckGroupedReads(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& before, const GroupEnv& group);
// the one row that an aggregate has without input is there for each domain row,
void RestoreEmptyGroups(PlannerState& st, Relation& rel, const DomainRows& rows, const GroupEnv& group);
// and LIMIT and OFFSET count the rows of one domain row.
Query LimitForDomain(PlannerState& st, const Query& query, const std::vector<std::string>& keys,
                     std::vector<SortKey> order, std::optional<uint64_t> limit, uint64_t offset);

// A subquery's rows for each distinct combination of the outer columns it reads. `query` selects
// them by equality with columns added to the outer relation, a form that every kind of subquery
// supports.
struct Unnested {
  QueryAst query;
  bool single_row = false;  // at most one row for each outer row
  std::shared_ptr<const Relation> rows;
  std::vector<std::string> outer_keys, inner_keys;
};
// Notes that what is added to `rel` from here on is only columns, until its rows change.
void KeepOuterRows(Relation& rel);
Unnested UnnestSubquery(PlannerState& st, Relation& outer, const QueryAst& sub, const OuterReads& reads);
// Joins the value of a subquery with at most one row to each outer row.
ExprAst JoinSingleRow(PlannerState& st, Relation& outer, const Unnested& sub, Position pos);
// The conjuncts of WHERE, given the columns that FROM provides.
using WhereConjuncts = std::function<std::vector<ExprAst>(const std::vector<ColumnRef>&)>;
// Plans `left JOIN LATERAL (subquery)`, applying `where` below the join where it only reads `left`.
Relation PlanLateralJoin(PlannerState& st, const TableRefAst& join, const WhereConjuncts& where);

// Helper to coerce BoundVal to target type (handling untyped NULL and string/date literals).
BoundVal CoerceTo(PlannerState& st, BoundVal val, Type target, Position pos, bool try_cast = false);

// Helper to resolve common type of two BoundVals (handling untyped NULL).
std::pair<BoundVal, BoundVal> UnifyPair(PlannerState& st, BoundVal a, BoundVal b, Position pos);

// Helper to determine the Quixote output type of a bound expression on a given column scope.
Type InferExprType(const std::vector<ColumnRef>& cols, const Expr& expr);

}  // namespace quixote::sql
