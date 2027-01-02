// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <tuple>
#include <string_view>
#include <vector>

#include "active_statement.h"
#include "plan_work.h"
#include "sql/ast.h"
#include "sql/cardinality.h"
#include "sql/catalog.h"
#include "sql/information_schema.h"
#include "sql/host_write.h"
#include "sql/types.h"
#include "stack_guard.h"
#include "quixote/table_function.h"

namespace quixote::detail {
class ScanPlan;
struct UnreadColumn;
using UnreadColumns = std::vector<UnreadColumn>;
}

namespace quixote::sql {

constexpr size_t kMaxExpansionDepth = 32;
// Each use of a view or an alias plans the subquery it stands for, so nesting such uses multiplies them.
constexpr size_t kMaxPlannedSelects = 20'000;
// Expanding `*` yields one output item per visible column, and nested views multiply columns, so a
// small statement (many stars over a wide input, or stars through nested views) can build an enormous
// SELECT list before binding and allocate it outside the query's memory budget. Cap the columns a
// single star expansion may yield; each level's output feeds the next as input, so this bounds the
// whole chain. The limit is generous for any real schema. Tests lower sql_max_expanded_columns on the
// planning thread to reach the cap with tiny inputs.
constexpr size_t kMaxExpandedColumns = size_t{1} << 20;
inline thread_local size_t sql_max_expanded_columns = kMaxExpandedColumns;

struct Untyped;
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
  bool whole = false;            // see BoundVal::whole
  // Parameter indices flowing through an unconstrained untyped-null column during inference.
  std::vector<size_t> untyped_params;
  // The name the query wrote for an output that was renamed because an earlier one has it.
  std::string written_name;
  // For a column that JOIN ... USING merged: the physical names of the columns behind it,
  // which stay in the relation, hidden.
  std::vector<std::string> merged_from;
  // A second name for the column before it. Queries can use it like any other, but no star
  // shows it and no NATURAL JOIN joins on it.
  bool second_name = false;
  // For one with `untyped_null`: nobody has to compute it. Otherwise it is a CASE or the like, whose condition can fail, and what
  // gives it a type still has to read it. See BareNullOf.
  bool plain_null = false;
  // The parts of a list, struct or map without a type of their own. Set operations give them that of the other arm, and nothing else
  // asks for them: for a function such a part is an INTEGER.
  std::shared_ptr<const Untyped> untyped_parts;
  // For a column whose type Quixote does not have: that type, and the error for a query that needs it. A name stands for it
  // like for any other column. In the query it is an Op::Unreadable, which fails when the query runs, if a check is missing.
  std::shared_ptr<const detail::UnreadColumn> unreadable;
};

// What a subquery in ON sees of the query around it: the columns of the two sides of that join. It
// cannot read the tables written before them (`before`), nor name the ones that are joined later.
struct OnScope {
  std::vector<ColumnRef> join, before;
  std::shared_ptr<const QueryAst> parsed;  // the planner copies the subquery each time; this is the original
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
struct JoinInputs;
struct SourceRead;
struct GroupedKeys;
struct GroupFilter;

// A UNION, or a UNION ALL that reads one, and the same rows before any UNION removed duplicates.
struct UnionRows {
  Query result, repeated;
};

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
  detail::TreePtr<const KeyJoin> key_join;
  // A left or right equijoin whose preserved input has a declared key.
  detail::TreePtr<const OuterJoin> outer_join;
  // The table or registered query this relation reads, when it was built by
  // reading one. Use `ReadsWholeSource` to ask whether it is still only that.
  std::shared_ptr<const SourceRead> source;
  // A query returning its grouping key, or a relation filtered by IN
  // over such a query. Keep the groups available for a later GROUP BY.
  std::shared_ptr<const GroupedKeys> grouped_keys;
  std::shared_ptr<const GroupFilter> group_filter;
  // Whoever reads it must check that `query` is still its result.
  std::shared_ptr<const UnionRows> union_rows;
  // What an outer join, or the inner joins on one side of it, were planned from. Conditions that
  // arrive later can still go below the join.
  detail::TreePtr<const JoinInputs> inputs;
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

// Which parts of a list, struct or map have no type of their own yet: the elements of [] and [NULL], or the
// field of {'a': NULL}. Their type says INTEGER until another value or a CAST decides.
struct Untyped {
  std::vector<size_t> params;  // the parameters that would take the type of this part, if it has none or if parts of it have none
  // Of a value that has such parts: those, by the name of the field, or "" for the elements of a list, or "key" and
  // "value" for those of a map.
  std::vector<std::pair<std::string, std::shared_ptr<const Untyped>>> parts;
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
  std::shared_ptr<const Untyped> untyped_parts;
  // No part of it is a DECIMAL that somebody declared or a number with a fraction. A whole number that needs more than 64
  // bits is a DECIMAL(p, 0) too, and `//` has to tell them apart: that of a declared DECIMAL is a DOUBLE, as in DuckDB.
  // For a list, a map or a struct it says the same of what is in it.
  bool whole = false;
  bool null_column = false;  // An untyped NULL that is a column. See KeepColumnType.
};

// Whether `//` takes a value of the type for a whole number, if it takes one, and so what is in a list, a map or a struct.
// `whole` is as above. Integers are whole without it.
bool IsWhole(const Type& type, bool whole);

struct CteEntry {
  std::string folded_name;
  Query query;
  std::vector<std::string> output_names;  // display column names
  std::vector<bool> untyped_nulls;        // bare NULL columns (see ColumnRef::untyped_null)
  std::vector<bool> plain_nulls;          // see ColumnRef::plain_null
  std::vector<std::shared_ptr<const Untyped>> untyped_parts;  // see ColumnRef::untyped_parts
  std::vector<bool> whole;                // see ColumnRef::whole
  std::vector<std::vector<size_t>> untyped_param_lists;
};

struct AggBinding {
  ExprAst ast;             // to compute equal aggregates once
  std::string physical;    // "__aggN"
  Expr agg_expr;           // pure Quixote aggregate expression (already aliased to physical)
  Type result_type = Type::Int64;
  bool is_count = false;   // true for COUNT(*) / COUNT(x) / COUNT(DISTINCT x) -> 0 on empty group
  bool untyped_null = false;
  std::vector<size_t> untyped_params;
  bool host = false;       // a function of the host: a group without rows does not give NULL
  bool whole = false;      // see BoundVal::whole
};

struct WindowBinding {
  ExprAst key_ast;         // structural key for deduplicating identical window calls
  size_t signature = 0;    // the hash of that of `key_ast`
  std::string physical;    // "__winN"
  Expr win_expr;           // pure Quixote window expression (already aliased to physical)
  Type result_type = Type::Int64;
  std::shared_ptr<WindowAst> spec;
  bool untyped_null = false;
  bool whole = false;      // see BoundVal::whole
};

// A call of unnest in an expression. Until ApplyUnnestCalls() no relation has its column.
struct UnnestCall {
  ExprAst written;
  std::string physical;  // the column with the elements
  Expr list;             // under that name
  BoundVal element;      // what the call is in its expression
};

struct GroupEnv {
  // Maps normalized AST key of a GROUP BY expression to its physical column & type.
  struct GroupKeyEntry {
    const ExprAst* ast = nullptr;
    std::string physical;
    Type type = Type::Int64;
    bool untyped_null = false;
    std::vector<size_t> untyped_params;
    bool whole = false;  // see BoundVal::whole
  };
  std::vector<GroupKeyEntry> keys;
  std::vector<AggBinding> aggs;
  std::unordered_multimap<std::string, size_t> places;  // in `aggs`, by the signature of each `ast`
  bool active = false;          // true when binding post-aggregate expressions (HAVING / SELECT / ORDER BY)
  bool collect_aggs = false;    // true during aggregate extraction pass
  bool allow_bare_cols = false; // false inside post-agg expressions unless matched to a group key
};

struct OuterContext {
  const std::vector<ColumnRef>* outer_cols = nullptr;
  const OuterContext* parent = nullptr;
  std::set<std::string> used_outer_physicals;  // physical columns of immediate outer referenced
};

struct PlannedSelect;

// The files that each path or pattern of a statement stands for, the scans it has opened,
// and metadata-only schemas inspected for catalog views without retaining open file handles.
struct StatementFileCache {
  struct Inspected {
    enum class Status : uint8_t { Ok, FailedNoFallback, FailedFallback, FailedConflict };
    Schema schema;
    std::shared_ptr<const detail::UnreadColumns> unread;
    Status status = Status::Ok;
  };
  std::map<std::pair<std::string, std::string>, std::vector<std::string>> lists;
  std::map<std::tuple<std::string, std::vector<std::string>, detail::FileScanOptions>, std::shared_ptr<detail::ScanPlan>> scans;
  std::map<std::tuple<std::string, std::vector<std::string>, detail::FileScanOptions>, Inspected> schemas;
};

// What a statement reads once, however often it or a part of it is planned: INSERT plans its source twice, and
// so does a statement whose parameters get their types. It ends with the last planning. The statement itself
// lives until it has run, and the snapshot would keep dropped tables in memory for that long.
struct StatementState {
  FileLooks file_looks;  // All passes of the planner share what one has seen.
  // `ast` is null if nobody wrote the statement. `time_us` is its time, or now.
  StatementState(const detail::ActiveStatement& active, const StatementAst* ast, std::optional<int64_t> time_us = {});
  // For a text in another language that is planned as a whole.
  StatementState(const detail::ActiveStatement& active, std::shared_ptr<const SqlText> text);
  StatementState(const detail::ActiveStatement& active, const StatementAst* ast, detail::CatalogSnapshot catalog,
                 StatementFileCache* shared_files = nullptr, bool metadata_only_scan = false)
      : StatementState(active, ast ? ast->text : nullptr, ast ? ast->source_text.size() : 0, std::move(catalog), {}) {
    if (shared_files) files = shared_files;
    metadata_only = metadata_only_scan;
  }
  StatementState(const StatementState&) = delete;
  StatementState& operator=(const StatementState&) = delete;
  ~StatementState();
  void Check() const { active.Check(); }

  const detail::ActiveStatement& active;  // for calls to the host
  const size_t text_size;  // for the limit on the work of planning
  // What the places of errors point to. The queries hold it, so it can outlive the planning.
  const std::shared_ptr<detail::SourceTexts> texts = std::make_shared<detail::SourceTexts>();
  // All table references of the statement read this snapshot, so a concurrent registration cannot make one
  // name mean two versions. It is taken when the statement can be found by Session::Close(), so that a
  // statement either is cancelled or finds no host.
  const detail::CatalogSnapshot catalog;
  // The wall clock in UTC, for current_date, now() and so on. That of the statement around this one, if any. Only
  // ReadAlone() changes it, before anything is planned with it.
  int64_t time_us;
  // Calls of table functions, and tables of catalogs that do not promise one moment for a statement.
  detail::HostTables host_tables;
  // Shared with a statement around this one. See ActiveStatement::Reads.
  detail::StatementReads* reads;
  // The table of a host that the statement writes to. It is asked for once, however often the statement is planned.
  std::unique_ptr<HostWrite> write;
  // For a statement that writes to a catalog of the host. It ends the transaction, so it cannot share the one of a
  // statement around it. Comes before it reads anything.
  void ReadAlone() noexcept;
  // Shared with nested metadata-only view resolution so table and view inspection see one file cache.
  StatementFileCache* files = &own_files_;
  // When true, file scans extract schema/unread metadata into `files->schemas` and release file handles immediately.
  bool metadata_only = false;

 private:
  StatementState(const detail::ActiveStatement& active, std::shared_ptr<const SqlText> text, size_t text_size,
                 detail::CatalogSnapshot catalog, std::optional<int64_t> time_us);
  const detail::TextScope text_scope_{&texts};
  const bool given_time_;
  detail::StatementReads own_reads_;
  detail::StatementReads* previous_reads_;
  StatementFileCache own_files_;
};

struct PlannerState {
  const Session& session;
  StatementState& statement;
  const std::map<std::string, Query>& per_call_tables;
  const std::vector<BoundParam>& params;
  detail::CatalogSnapshot catalog = statement.catalog;
  // A budget for the work of planning this pass, installed while this state lives (see plan_work.h). Every
  // expression walk the pass makes is charged against it, so a tiny statement cannot build an enormous
  // expression tree, and a long pass still answers a cancel. Nested passes (type inference) save and
  // restore the budget around their own. These come after every member that a construction can set by
  // position, so positional initialization still reaches `catalog`.
  detail::PlanWork plan_work{detail::PlanWorkFor(statement.text_size), [this] { statement.Check(); }};
  detail::PlanWorkScope plan_work_scope{plan_work};
  const TableResolver* table_resolver = nullptr;
  uint64_t next_col_id = 0;
  std::vector<std::vector<CteEntry>> cte_stack;
  // The common table expressions being planned, the innermost last. None of them can be read yet.
  std::vector<const CteAst*> planned_ctes;
  // The columns of the queries around the one being planned, the nearest last. Nothing reads them
  // here. They tell a column that is out of reach from one that does not exist. `reader` is the
  // part of the subquery being planned, such as "in FROM", or empty when that part cannot be at fault.
  // `select` is the query around it, whose aliases it could name, or null. With `beside`, these are
  // tables in the same FROM, which only a LATERAL subquery could name.
  struct OuterColumns {
    const std::vector<ColumnRef>* columns;
    std::string_view reader;
    const PlannedSelect* select = nullptr;
    bool beside = false;
    // The place of the subquery, and the SELECT to plan again if one inside it reads these columns. Null if nothing does.
    Position subquery{};
    const SelectAst* part_of = nullptr;
    bool only_from = false;  // no clause of the subquery itself names them, so its FROM is at fault
  };
  std::vector<OuterColumns> outer_scopes;
  const PlannedSelect* select = nullptr;  // the innermost SELECT being planned
  const SelectAst* can_plan_again = nullptr;  // the innermost one that PlanSelectQuery plans
  size_t planned_selects = 0;  // how many so far, each time one is planned
  void CountSelect(Position pos);  // fails for one too many
  // What the planner learned about a subquery the first time it planned it. Finding this out again
  // would plan the subqueries inside it twice, and so double the work with each level.
  struct SubqueryFacts {
    std::optional<std::vector<ColumnRef>> from;  // the columns of its FROM; only their names and types hold
    std::optional<bool> reads_outer;             // PartReadsOuter
    std::optional<bool> parts_read_outer;        // PartsReadOuter, once something asked for it
    bool push_conditions = true;                 // for LATERAL: whether conditions may move to the tables on its left
  };
  std::map<std::shared_ptr<const QueryAst>, SubqueryFacts> subquery_facts;
  SubqueryFacts& FactsOf(const std::shared_ptr<QueryAst>& sub) {
    return subquery_facts[sub->on_scope ? sub->on_scope->parsed : sub];
  }
  // The views that this statement has parsed: temporary or not, catalog, schema and name. A view that
  // is read again gives the same syntax tree, which `subquery_facts` goes by.
  std::map<std::tuple<bool, std::string, std::string, std::string>, std::shared_ptr<const StatementAst>> parsed_views;
  std::set<std::string> active_views;
  bool unknown_function = false;  // set before an error says so
  // What a subquery has failed to read of the queries around it, set before the error says so. Whoever goes on after such
  // an error puts back what was here before.
  struct FailedReads {
    using Places = std::set<size_t>;  // offsets
    bool outer = false;                    // a column that is out of reach
    const SelectAst* plan_again = nullptr;  // the SELECT to plan once more, now that there is a new entry below
    Places aggregates;  // where the SELECTs begin whose subqueries read their aggregates or computed group keys
    Places further_in;  // where the subqueries begin that have another one inside which reads the query around them
  };
  FailedReads reads;
  size_t expansion_depth = 0;
  bool in_persistent_view = false;
  bool allow_temp_in_view = true;
  // The table that an UPDATE, DELETE or MERGE changes, at the version it read (ReadTarget in rewrite.h).
  std::optional<Query> rewrite_source;
  // Where a call of unnest goes while an expression is bound that can have one; see UnnestScope.
  std::vector<UnnestCall>* unnest_calls = nullptr;
  // INSERT ... VALUES: this VALUES list binds each value with its column's type, as CAST
  // would, so an untyped NULL or a string converts directly.
  const ValuesAst* insert_values = nullptr;
  std::vector<Type> insert_value_types;
  // Optional parameter type inference sink (non-null only during InferParameterTypes).
  // Records every distinct candidate constraint type seen for each parameter in encounter order.
  std::vector<std::vector<Type>>* inferred_params = nullptr;
  // True across every pass of RunInferencePass, including bound-placeholder retries.
  bool inferring_types = false;
  // Already-bound parameters supplied during partial inference (e.g. non-null columns
  // alongside Arrow NULL columns in ADBC, so bound read_parquet(?) paths can resolve schemas).
  const std::vector<std::optional<BoundParam>>* known_params = nullptr;
  // Placeholder type substituted for unconstrained untyped NULLs during inference.
  // PlanForTypes probes a second placeholder type to distinguish real Int32 constraints
  // from placeholder artifacts across arbitrary expressions and composite types.
  Type placeholder_type = Type::Int32;
  // Per-SELECT filter and LIMIT hints for information_schema.* references in FROM.
  std::unordered_map<const TableRefAst*, InformationSchemaHint> info_schema_hints;
  // INSERT destination column types (Tier 2, applied after Tier 1 constraints and before
  // Tier 3 generic defaults).
  std::vector<std::optional<Type>> inferred_insert_types;
  // Generic fallback types (Tier 3, e.g. from IS NULL or bare SELECT items).
  std::vector<std::optional<Type>> inferred_param_defaults;
  // Whether what is known of one parameter can say something of another one. They have to fit each other, as in coalesce($1, $2), or are
  // inside of lists and structs, which can meet later.
  bool types_depend = false;
  // Whether a value is looked up in a list and neither has a type. INTEGER is a guess for both then, or certain with `settle_elements`.
  bool open_elements = false;
  bool settle_elements = false;
  // Monotonic counter incremented whenever an unbound parameter (or an untyped-null
  // column/key/aggregate flowing from one) is bound during inference, or one that is unknown.
  uint64_t param_refs_seen = 0;
  size_t last_column = 0;  // where PhysicalIn found the one before
  // BoundVal::whole for all the parts, so far, that the value being bound can come from. None if it has none, as for a
  // literal that is made without binding its parts. Such a value is not whole unless something says so.
  std::optional<bool> whole_parts;
  void CountPart(bool whole) { whole_parts = whole_parts.value_or(true) && whole; }
  // The elements that the lambdas around the expression at hand read, the innermost last, by ExprAst::param_index of their call.
  std::vector<std::pair<int64_t, BoundVal>> elements;
  struct ElementScope {
    ElementScope(PlannerState& st, int64_t number, BoundVal element) : st(st) { st.elements.emplace_back(number, std::move(element)); }
    ~ElementScope() { st.elements.pop_back(); }
    ElementScope(const ElementScope&) = delete;
    ElementScope& operator=(const ElementScope&) = delete;
    PlannerState& st;
  };
  // Whether planning may end at a table that needs an unknown parameter, by UnboundTableParam.
  bool ends_at_unknown = false;
  // Uncorrelated IN subqueries planned during join-region pushdown checks that were
  // deferred (not selective or throwing probe cast) so DecorrelateInSubquery reuses them.
  std::vector<std::pair<const QueryAst*, Relation>> cached_uncorr_in;
  // Keeps the first ones, after planning has failed. Another syntax tree can get the address of one that is gone.
  void ForgetPlans(size_t keep) {
    if (cached_uncorr_in.size() > keep) cached_uncorr_in.erase(cached_uncorr_in.begin() + static_cast<ptrdiff_t>(keep), cached_uncorr_in.end());
  }
  // current_date, today(), current_timestamp and now() all read the time of the statement.
  std::chrono::sys_days StatementDate() const {
    constexpr int64_t kDayUs = 86400LL * 1000000LL;
    const int64_t days = statement.time_us / kDayUs - (statement.time_us % kDayUs < 0);
    return std::chrono::sys_days{std::chrono::days{days}};
  }

  std::string FreshCol(std::string_view prefix = "__c") {
    return std::string(prefix) + std::to_string(next_col_id++);
  }
};

// The calls of host functions in one SELECT list (implemented in host_calls.cc).
class HostCalls {
 public:
  // With `groups`, the rows of the relation are groups, whose aggregates are columns by now.
  HostCalls(PlannerState& st, Relation& rel, bool groups = false) : st_(st), rel_(rel), groups_(groups) {}
  bool In(const std::vector<SelectItemAst>& items) const;
  // Adds each call to the rows of the relation as a column, which then stands in its place. A call that takes an
  // aggregate stays, because it can only come after the grouping.
  void Take(std::vector<SelectItemAst>& items);
  // The same for another clause, into which an alias has brought calls of the items.
  void TakeFrom(ExprAst& clause) { Replace(clause, true); }
  // What GROUP BY or ORDER BY `expr` means: the item as it is now if `expr` repeats one as it
  // was written. Any other call in `expr` fails. ORDER BY can use aliases inside `expr`.
  ExprAst GroupKey(const ExprAst& expr, const std::vector<SelectItemAst>& items) const;
  ExprAst OrderKey(ExprAst expr, const std::vector<SelectItemAst>& items) const;
  // Grouping treats a constant in its own way, and a column with the result is none.
  void RefuseConstant() const;

 private:
  struct Call {
    ExprAst written, column;
    bool needed;  // Whether the query needs the call for every row.
    bool constant;
  };
  void Replace(ExprAst& ast, bool needed);
  const ExprAst* Repeated(const ExprAst& expr, const std::vector<SelectItemAst>& items) const;
  ExprAst AddColumn(const std::shared_ptr<const detail::HostFunction>& function, const ExprAst& call, bool needed);

  PlannerState& st_;
  Relation& rel_;
  const bool groups_;
  std::vector<Call> calls_;
  std::vector<SelectItemAst> written_;  // The items before Take.
};
// The host function that `call` names, or null. Fails in a persistent view, which would
// outlive the function.
// The names in `aggregates` for the parser.
HostAggregateNames NamesOf(std::shared_ptr<const detail::HostAggregates> aggregates);
// The call of an aggregate function of the host over the rows where `filter`, if any, is true.
struct HostAggregateCall {
  Expr call;
  Type type;
};
HostAggregateCall BindHostAggregate(PlannerState& st, const ExprAst& call, std::optional<Expr> filter,
                                    const std::function<BoundVal(const ExprAst&, std::optional<Type>)>& bind);
// Fails for a call of a host aggregate among these, in a subquery that reads columns of the outer query.
void RefuseCorrelated(const GroupEnv& groups);
std::shared_ptr<const detail::HostFunction> FindHostFunction(const PlannerState& st, const ExprAst& call);
// Fails when `expr` calls a host function. `place` says where, as in "WHERE".
void RefuseHostCalls(const PlannerState& st, const ExprAst& expr, std::string_view place);
bool HasHostCall(const PlannerState& st, const ExprAst& expr);
// The same for the clauses in which no alias can stand for a call, or which look aliases up later.
void RefuseHostCallsOutsideItems(const PlannerState& st, const SelectAst& sel);

// Whether SQL converts `value` to `type` for a host function without a CAST.
bool ConvertsImplicitly(const BoundVal& value, const Type& type);
// Letters, digits and underscores, and not a digit first.
bool IsPlainName(std::string_view name);

// Functions of the host in FROM (implemented in table_functions.cc). The function by this name, or null.
std::shared_ptr<const detail::HostTableFunction> FindTableFunction(const PlannerState& st, std::string_view name);
// The arguments of the call `ref` in the order and of the types that `function` declares, whether the call
// gives them by position or by name. Nothing if one depends on a parameter of the statement without a value,
// whose type is then recorded.
std::optional<detail::TableFunctionArguments> ArgumentsOfCall(PlannerState& st, const std::string& name,
                                                              const TableFunction& function, const TableRefAst& ref);
// What stands in AT (...) behind the name of a table, if anything.
std::optional<TableVersion> VersionOf(PlannerState& st, const TableRefAst& ref);

// A SELECT while it is planned, for the subqueries in it.
struct PlannedSelect {
  PlannedSelect(PlannerState& st, const SelectAst& sel) : sel(sel), st_(st), before_(std::exchange(st.select, this)) {}
  ~PlannedSelect() { st_.select = before_; }
  PlannedSelect(const PlannedSelect&) = delete;
  PlannedSelect& operator=(const PlannedSelect&) = delete;

  const SelectAst& sel;
  // The columns of its FROM, once that and WHERE are planned. Only kept for the subqueries in its other clauses.
  std::vector<ColumnRef> from;

 private:
  PlannerState& st_;
  const PlannedSelect* before_;
};

// Shared helper functions across planner.cc and decorrelate.cc:
Table MakeDummyOneRowTable();
// max_column_bytes bounds the text of one output column; the default is the
// 32-bit offset limit the Utf8 result can hold, and tests lower it.
Table MakeUtf8Table(std::vector<std::string> col_names, std::vector<std::vector<std::string>> rows,
                    size_t max_column_bytes = size_t(INT32_MAX));
// Rows in which every value is a literal, or a null, of its column's type. One of a nested type is from TryFoldNested. The fields of `schema` become
// nullable where there is a null. A batch ends before it has more than so many bytes of text, whose offsets
// can be 32-bit. Its rows are one thread's share of the work.
Table TableOfLiterals(Schema schema, std::span<const std::vector<Expr>> rows, uint64_t memory_limit,
                      size_t batch_rows = 32768, size_t batch_text = size_t{64} << 20);
// `override_names` can be shorter than the columns, which then keep their other names.
// The columns of UnreadOf(q) get their places among the others.
Query RenameToFresh(PlannerState& st, const Query& q, std::string qualifier,
                    std::vector<ColumnRef>& out_cols,
                    const std::vector<std::string>* override_names = nullptr);
// Whoever computes a column without BindExpr has to ask this first. Otherwise the query fails only when it runs.
void RequireReadable(const ColumnRef& column, Position pos);

// The error for a list of names after an alias, a WITH query or a view.
std::string TooManyNames(size_t names, size_t columns);

const ColumnRef* ResolveColumn(const std::vector<ColumnRef>& cols, std::string_view qualifier,
                               std::string_view name, Position pos, bool allow_missing = false);

// The field of a struct column.
ExprAst FieldOf(const ColumnRef& column, const std::string& field, Position pos);

// AST structural inspection helpers:
bool IsAggregateCall(const ExprAst& ast);  // the call itself, not its arguments, and not one with OVER
bool IsGroupingCall(const ExprAst& ast);
[[noreturn]] void FailGrouping(const ExprAst& call);  // for one without groups
bool ContainsAggregate(const ExprAst& ast);
bool ContainsWindow(const ExprAst& ast);
// Whether an expression calls unnest, outside of its subqueries. A SELECT with such an item does not
// have one row for each row or group that it reads.
bool ContainsUnnest(const ExprAst& ast);
bool ContainsUnnest(const SelectAst& sel, const std::vector<OrderAst>& order_by);
// Whether a call by this lowercase name without OVER is an aggregate.
bool IsAggregateName(std::string_view fn);
// The frame of a window, or the default one. `order_type` is the type of its first order key.
WindowFrame BindWindowFrame(PlannerState& st, const WindowAst& spec, const std::vector<ColumnRef>& cols,
                            std::optional<Type> order_type);
bool ContainsSubquery(const ExprAst& ast);
// Whether this is CURRENT_DATE or CURRENT_TIMESTAMP, unless a column in scope has that name.
bool IsCurrentDateOrTimestamp(const ExprAst& ast);
// Whether an expression has a value of its own, without columns, subqueries or aggregates. Where no
// column can be in scope, `no_columns`, CURRENT_DATE and CURRENT_TIMESTAMP have one too.
// `own_elements` is the lowest number of a function over a list inside of the whole expression, whose elements it can read.
bool IsStandaloneExpr(const ExprAst& ast, bool no_columns = false, int64_t own_elements = INT64_MAX);
// With `cols`, two spellings of one of those columns or of a field are equal, as `k` and `t.k` can be,
// or `s.a` and `(s).a`.
bool AstStructurallyEqual(const ExprAst& a, const ExprAst& b, const std::vector<ColumnRef>* cols = nullptr);
// The column that `ast` reads and the fields it takes of it, so that t.s.a, s.a, (s).a and s['a'] give the
// same. Empty for any other expression. Two expressions that have one are equal if it is the same.
std::vector<std::string> ColumnPath(const ExprAst& ast, const std::vector<ColumnRef>& cols);
// A text to find an expression among many. Equal ones have the same. Others can have it too, so AstStructurallyEqual has
// to decide on each hit.
std::string AstSignature(const ExprAst& a);
// How much of a signature counts. A test sets it to zero, so that all are the same.
inline std::atomic<size_t> signature_length{SIZE_MAX};
// Whether two windows have the same PARTITION BY and ORDER BY, and the same frame.
bool SameWindowKeys(const WindowAst& a, const WindowAst& b, const std::vector<ColumnRef>* cols = nullptr);
bool SameWindowFrame(const WindowAst& a, const WindowAst& b, const std::vector<ColumnRef>* cols = nullptr);
std::string ExprDefaultName(const ExprAst& ast, const std::vector<ColumnRef>& cols);
// The name of an output, before one that repeats it gets another.
std::string OutputName(const SelectItemAst& item, const std::vector<ColumnRef>& cols);
// Replaces each star with the columns it selects, after EXCLUDE and REPLACE. Fails with ResourceLimit
// once the columns it would yield pass sql_max_expanded_columns, so a star over a wide input (or stars
// multiplied through nested views) cannot build an unbounded SELECT list outside the memory budget.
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
bool TryApplyUncorrelatedPositiveIn(PlannerState& st, Relation& rel, const ExprAst& probe_ast,
                                    Relation& inner, Position pos);

// Names that only the SELECT list defines (implemented in select_names.cc). `input` is what
// FROM provides. An input column wins over an alias of the same name; HAVING takes a group
// key first, then an alias. Aliases inside nested subqueries are not resolved.
void ResolveItemAliases(std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input);
// The keys of a grouped SELECT whose stars and aliases of items are resolved, with those that name an item resolved too.
std::vector<ExprAst> ResolveGroupKeys(SelectAst& sel, const std::vector<ColumnRef>& input);
void ResolveAliases(ExprAst& expr, const std::vector<SelectItemAst>& items, const std::vector<ColumnRef>& input);
void ResolveHavingAliases(ExprAst& having, const std::vector<SelectItemAst>& items,
                          const std::vector<ColumnRef>& input, const std::vector<ExprAst>& group_keys);
// The expression of the item named `name`, or null when there is none. Fails when items with
// different expressions share the name.
const ExprAst* FindAlias(std::span<const SelectItemAst> items, const ExprAst& name,
                         const std::vector<ColumnRef>& input);
// For each output, whether an earlier one with its name is the same expression.
std::vector<bool> RepeatedOutputs(const std::vector<std::string>& names, const std::vector<SelectItemAst>& items,
                                  const std::vector<ColumnRef>& input);
// Fails when `key`, a bare name in ORDER BY or DISTINCT ON, is the name of two outputs that
// are different expressions. `names` holds the names as the query wrote them.
void RequireOneOutput(const ExprAst& key, bool distinct_on, const std::vector<std::string>& names,
                      const std::vector<bool>& repeats);
std::optional<ExprAst> ResolveWhereAliases(const SelectAst& sel, const std::vector<ColumnRef>& input);
// All of them at once for a correlated subquery, whose names must be settled before the
// remaining ones are looked up in the outer query.
SelectAst ResolveSubqueryAliases(const SelectAst& sel, const std::vector<ColumnRef>& input);
// DuckDB looks for some names in the queries around a SELECT before it takes them for an alias of the
// SELECT list: those in the aggregates of HAVING, and those in QUALIFY and the windows it uses, but
// not an alias in GROUP BY. An alias in HAVING or QUALIFY stands for its expression as it is written,
// and the same holds for the names in there. The functions above take the alias. This one fails where
// that would be another value. `own` is what FROM provides.
void RefuseHiddenAliases(const PlannerState& st, const SelectAst& sel, const std::vector<ColumnRef>& own);
// ORDER BY ALL as one ordinal for each output column.
std::vector<OrderAst> ExpandOrderByAll(const std::vector<OrderAst>& order_by, size_t outputs);

// Decorrelator & Expression Binder (implemented in decorrelate.cc):
BoundVal BindExpr(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                  GroupEnv* group_env = nullptr,
                  std::vector<WindowBinding>* windows = nullptr,
                  std::optional<Type> expected_type = std::nullopt);
// The functions of math_functions.cc, or nothing when `fn` is not one of them.
std::optional<BoundVal> BindMathFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows);
// One of &, |, <<, >> and xor on two integers.
BoundVal BindBitOperator(PlannerState& st, std::string_view op, BoundVal l, BoundVal r, Position pos);
// `what` names the function or operator in an error.
BoundVal BindPower(PlannerState& st, const std::string& what, BoundVal base, BoundVal exponent, Position pos);
// Whether BindMathFunction binds this name. All of these functions give NULL for a NULL argument.
bool IsMathName(std::string_view fn);
bool IsSqlIntegerLiteral(const ExprAst* ast);
// The functions of date_functions.cc, or nothing when `fn` is not one of them.
std::optional<BoundVal> BindDateFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows);
// Gives a parameter a type for the case that nothing else in the statement does.
void RecordParamDefault(PlannerState& st, const BoundVal& val, Type target);
// The position in s[position], substr and their kind: an integer that can be negative.
Expr BindStringPosition(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                        std::vector<WindowBinding>* windows);
// The functions of text_functions.cc, or nothing when `fn` is not one of them.
std::optional<BoundVal> BindTextFunction(PlannerState& st, const std::string& fn, const ExprAst& ast,
                                         const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                                         std::vector<WindowBinding>* windows);
BoundVal DefaultUntypedNull(PlannerState& st, BoundVal val, Type fallback);
// Retypes untyped-null result leaves inside compound conditionals while preserving
// any conditions/operands (e.g. CASE WHEN 1 % 0 = 0 THEN NULL ELSE NULL END).
Expr RewriteUntypedNullExpr(Expr expr, Type target);
// A column with `untyped_null` as an expression without a type. It reads the column, unless nobody has to compute that.
Expr BareNullOf(const ColumnRef& column);
bool IsPureUntypedNullExpr(const Expr& expr);
// Joins the terms of a long AND, OR or concatenation into a tree of little depth.
Expr FoldBalanced(std::vector<Expr> terms, Expr (Expr::*join)(Expr) const);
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

// The statement with a number in the place of each parameter and expression after LIMIT, OFFSET and FETCH. Nothing if it has none of
// these. Everything that looks at a limit then finds it as if it were written there.
std::optional<StatementAst> WithLimits(StatementState& statement, const Session& session, const StatementAst& stmt,
                                       const std::vector<BoundParam>& params);

// Query planner (implemented in planner.cc):
Relation PlanQuery(PlannerState& st, const QueryAst& ast, const Relation* aggregate_parent = nullptr);
Relation PlanFromClause(PlannerState& st, const TableRefAst* from);
// The table or view that a query of the session reads by this name, if there is one.
std::optional<Relation> FindNamedTable(PlannerState& st, const std::string& name, Position pos);
Relation PlanFromWithPredicates(PlannerState& st, const TableRefAst& from, std::vector<ExprAst> preds);
void ApplyConjuncts(PlannerState& st, Relation& rel, std::vector<ExprAst> preds);
std::vector<ExprAst> Conjuncts(const ExprAst& pred);
// Whether a condition without subqueries can fail on some row.
bool CanFail(PlannerState& st, const ExprAst& condition, const std::vector<ColumnRef>& columns);
// In a chain of LATERAL, each join looks for an order again, and at all joins before it. So it does that for so many tables.
inline constexpr size_t kMostTablesBesideLateral = 8;
// How many tables the inner joins that `rel` comes from can still give to the joins around them. At least one.
size_t TablesToOrder(const Relation& rel);
// Whether a condition of the joins that `rel` comes from can fail.
bool JoinsCanFail(PlannerState& st, const Relation& rel);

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

// Correlated subqueries (names in decorrelate.cc, rewrite in unnest.cc).

// Whether `ast` names something in `cols`: any column with that name (even an ambiguous one), a table
// with that name, whose rows it then means, or, for qualifier.name, a struct column named by the
// qualifier. Such a reference belongs to that scope. An ambiguous one, and a row, which is not
// supported, are reported when they are bound there.
bool ScopeHas(const std::vector<ColumnRef>& cols, const ExprAst& ast);

// Whether `ast`, which names something in `cols`, is a field of a struct column there and not a column. As a group key
// it is a computed one.
bool NamesField(const std::vector<ColumnRef>& cols, const ExprAst& ast);

// Settles the names in one condition of the ON of a join, before the tables after it are collected.
// `starts` holds the first leaf of the join, and before it those of the joins around it that have it on
// their right side. As in DuckDB, a name that no table of the join has belongs to the nearest table
// before it, which a comma or parentheses separate from the join. A subquery gets its OnScope.
void SettleOnNames(PlannerState& st, ExprAst& condition, const std::vector<Relation>& leaves,
                   const std::vector<size_t>& starts);
// The same for an outer, semi or anti join, whose condition reads only the columns of its two sides.
void SettleOnNames(ExprAst& condition, const std::vector<ColumnRef>& columns);

// Fails if a query around this one, and not `own`, has the column that `ast` names. It is out of reach.
void RefuseOuterRead(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& own);
// Fails if an aggregate, or GROUPING(), reads only columns of queries around this one. SQL evaluates it there.
void RefuseOuterAggregate(PlannerState& st, const ExprAst& call, const std::vector<ColumnRef>& own);
// The same for each aggregate in an expression of a subquery with the tables `own`, once FindOuterReads has settled its
// names: an outer column has a physical name.
void RefuseOuterAggregates(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& own);
// Fails if a call cannot work whatever its columns are, because the function is unknown or not
// supported. For a call in a grouped SELECT that failed: a missing group key is not its first problem.
void RefuseUnsupportedCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols);
// Reports a name in a grouped SELECT that is no group key.
[[noreturn]] void FailUngrouped(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols);

// Planning that can fail while the statement goes on. Undo takes back what it has left behind.
class PlanAttempt {
 public:
  explicit PlanAttempt(PlannerState& st) : st_(st), before_(st.reads), plans_(st.cached_uncorr_in.size()) { st.reads.outer = false; }
  bool ReadOuter() const { return st_.reads.outer; }
  void Succeed() { st_.reads.outer = before_.outer; }
  void Undo() {
    st_.reads = before_;
    st_.ForgetPlans(plans_);
  }

 private:
  PlannerState& st_;
  const PlannerState::FailedReads before_;
  const size_t plans_;
};

// Calls `plan`, and again if a subquery in it has failed because it reads an aggregate or a computed key of the SELECT
// around it, or a query further out. Few do, and looking for that takes time. `part` is that SELECT. It stands only for
// itself, so any one will do for a part of a statement that is not a SELECT.
template <typename Plan>
auto PlanWithSubqueries(PlannerState& st, const SelectAst& part, const Plan& plan) -> decltype(plan()) {
  struct Innermost {
    PlannerState& st;
    const SelectAst* before;
    ~Innermost() { st.can_plan_again = before; }
  } const innermost{st, std::exchange(st.can_plan_again, &part)};
  const size_t plans = st.cached_uncorr_in.size();
  for (;;) {
    std::exception_ptr error;
    try {
      return plan();
    } catch (const EngineError&) {
      error = std::current_exception();
    }
    // Not in the handler, as in WithCleanup.
    if (st.reads.plan_again != &part) std::rethrow_exception(std::move(error));
    st.reads.plan_again = nullptr;
    st.ForgetPlans(plans);
    // It can turn out now that something reads an outer query.
    for (auto& [query, facts] : st.subquery_facts) {
      if (facts.reads_outer == false) facts.reads_outer.reset();
      if (facts.parts_read_outer == false) facts.parts_read_outer.reset();
    }
  }
}

// Scoped planner hints for information_schema.* catalog/schema/table pushdown.
class InfoSchemaHintsScope {
 public:
  InfoSchemaHintsScope(PlannerState& st, const SelectAst& sel, const std::vector<OrderAst>& order_by,
                       std::optional<uint64_t> limit, uint64_t offset);
  InfoSchemaHintsScope(PlannerState& st, const TableRefAst& from, const std::vector<ExprAst>& preds);
  ~InfoSchemaHintsScope();
  InfoSchemaHintsScope(const InfoSchemaHintsScope&) = delete;
  InfoSchemaHintsScope& operator=(const InfoSchemaHintsScope&) = delete;

 private:
  void Init(const TableRefAst& from, const std::vector<const ExprAst*>& where_conjuncts,
            const SelectAst* sel, const std::vector<OrderAst>* order_by,
            std::optional<uint64_t> limit, uint64_t offset);
  PlannerState& st_;
  std::vector<std::pair<const TableRefAst*, std::optional<InformationSchemaHint>>> saved_;
};

// While a subquery is planned: the columns of the query around it, for the error above.
class OuterScope {
 public:
  // For the tables beside a LATERAL subquery that it cannot read.
  OuterScope(PlannerState& st, const std::vector<ColumnRef>& columns, std::string_view reader, bool beside = true)
      : st_(st) {
    st.outer_scopes.push_back({&columns, reader, nullptr, beside});
  }
  // For a subquery, which could also name an alias of the SELECT around it, except in LATERAL.
  OuterScope(PlannerState& st, const std::vector<ColumnRef>& columns, const QueryAst& sub, bool lateral = false);
  ~OuterScope() { st_.outer_scopes.resize(st_.outer_scopes.size() - scopes_); }
  OuterScope(const OuterScope&) = delete;
  OuterScope& operator=(const OuterScope&) = delete;
  // Plans the common table expressions of a subquery, and the FROM of one that is a SELECT. Neither
  // can read the outer query.
  CteScope PlanCtes(const QueryAst& sub);
  Relation PlanFrom(const QueryAst& sub);
  // The same, for a SELECT whose facts do not tell its columns yet. Nothing if a derived table in it reads the outer query,
  // which PlanPartsForOuter then plans. A FROM that needs none of that is planned once. After PlanCtes, like PlanFrom.
  std::optional<Relation> PlanFromAlone(const std::shared_ptr<QueryAst>& sub);

 private:
  PlannerState& st_;
  size_t scopes_ = 1;
  std::optional<PlannedSelect> select_;  // the subquery
};

// While a derived table without LATERAL is planned: it does not see the tables beside it.
class WithoutTablesBeside {
 public:
  explicit WithoutTablesBeside(PlannerState& st) : st_(st) {
    for (; !st.outer_scopes.empty() && st.outer_scopes.back().beside; st.outer_scopes.pop_back())
      hidden_.push_back(st.outer_scopes.back());
  }
  ~WithoutTablesBeside() { st_.outer_scopes.insert(st_.outer_scopes.end(), hidden_.rbegin(), hidden_.rend()); }
  WithoutTablesBeside(const WithoutTablesBeside&) = delete;
  WithoutTablesBeside& operator=(const WithoutTablesBeside&) = delete;

 private:
  PlannerState& st_;
  std::vector<PlannerState::OuterColumns> hidden_;
};

template <class Visit>
void ForEachPart(const WindowAst& window, const Visit& visit) {
  for (const auto& p : window.partition_by) visit(p);
  for (const auto& o : window.order_by) visit(o.expr);
  if (const auto& frame = window.frame) {
    if (frame->start.offset) visit(*frame->start.offset);
    if (frame->end.offset) visit(*frame->end.offset);
  }
}

// Calls `visit` for each expression in `ast` that `ast` evaluates itself. Subqueries are
// planned on their own, but what IN or ANY compares with one belongs to `ast`.
template <class Visit>
void ForEachPart(const ExprAst& ast, const Visit& visit) {
  for (const auto& arg : ast.args) visit(arg);
  if (ast.filter) visit(*ast.filter);
  if (ast.window) ForEachPart(*ast.window, visit);
}

// The filter of an expression, to be changed. Copies of an expression share it with the original, and that belongs to the
// statement, which can be planned again. So this gives `ast` one of its own.
inline ExprAst& OwnFilter(ExprAst& ast) {
  ast.filter = std::make_shared<ExprAst>(*ast.filter);
  return *ast.filter;
}

// Whether an expression, or one that ForEachPart finds in it, is what `is` looks for.
template <class Is>
bool AnyPart(const ExprAst& ast, const Is& is) {
  detail::CheckStack();
  bool found = is(ast);
  if (!found) ForEachPart(ast, [&](const ExprAst& part) { found = found || AnyPart(part, is); });
  return found;
}

// Calls `f` for each column that an expression names. A subquery inside it is not entered, except
// for the left side of IN, ANY and ALL.
template <class Expr, class F>
  requires std::same_as<std::remove_const_t<Expr>, ExprAst>
void ForEachColumn(Expr& ast, const F& f) {
  if (ast.kind == ExprKind::Column) {
    f(ast);
    return;
  }
  for (auto& a : ast.args) ForEachColumn(a, f);
  if constexpr (!std::is_const_v<Expr>) {  // copies of an expression share these
    if (ast.filter) ast.filter = std::make_shared<ExprAst>(*ast.filter);
    if (ast.window) ast.window = std::make_shared<WindowAst>(*ast.window);
  }
  if (ast.filter) ForEachColumn(*ast.filter, f);
  if (ast.window) {
    for (auto& p : ast.window->partition_by) ForEachColumn(p, f);
    for (auto& o : ast.window->order_by) ForEachColumn(o.expr, f);
  }
}

// A correlated SELECT with each name settled. An outer column has its physical name, and any other
// name is one of the subquery's own.
struct OuterReads {
  SelectAst sel;
  std::vector<OrderAst> order_by;
  std::vector<size_t> columns;  // the outer columns it reads, in ascending order
  std::vector<ColumnRef> own;   // the columns of its own tables
  bool further_in = false;      // whether one of its subqueries reads outer columns
  bool uses_window = false;     // one of its WINDOW definitions
};
OuterReads FindOuterReads(const PlannerState& st, const QueryAst& sub, const std::vector<ColumnRef>& own,
                          const std::vector<ColumnRef>& outer);

// The distinct combinations of outer columns that a subquery is planned for.
struct KeyColumn {
  std::string outer, inner;  // physical names in the outer relation and in the domain
  Type type;
  bool nullable;
};
struct Domain {
  Relation rel;                              // the outer columns read. They have no names to match.
  std::map<std::string, std::string> names;  // from physical names in the outer relation to those in `rel`
  std::vector<KeyColumn> keys;               // identify one of its rows
};
// Rows of a subquery for each row of a domain, which is one of the tables in its FROM. Its
// expressions read the domain as ExprKind::Outer, a constant within the subquery.
struct DomainRows {
  const Domain& domain;
  std::vector<std::string> keys;  // the columns that hold the domain's keys, in the stage planned last
  bool single = false;            // at most one row for each row of the domain
  bool ordered = false;           // whether a query around this one sees the order of ORDER BY
};
Relation PlanSelectForDomain(PlannerState& st, const SelectAst& sel, const std::vector<OrderAst>& order_by,
                             std::optional<uint64_t> limit, uint64_t offset, DomainRows& rows);
// The one row that an aggregate without GROUP BY has, for each domain row without input too.
void RestoreEmptyGroups(PlannerState& st, Relation& rel, const DomainRows& rows, const GroupEnv& group);
// LIMIT and OFFSET that count the rows of one domain row.
Query LimitForDomain(PlannerState& st, const Query& query, const std::vector<std::string>& keys,
                     std::vector<SortKey> order, std::optional<uint64_t> limit, uint64_t offset);
// LIMIT 1 for each domain row, with these columns of the row that is first in the order. It keeps one row for each of them
// in memory, where LimitForDomain keeps all rows. That one is faster if there are few. Nothing if an aggregate cannot do it.
std::optional<Query> FirstForDomain(PlannerState& st, const Query& query, const std::vector<std::string>& keys,
                                    const std::vector<std::string>& columns, const std::vector<SortKey>& order);

// A subquery's rows for each distinct combination of the outer columns it reads. `query` selects
// them by equality with columns added to the outer relation, a form that every kind of subquery
// supports.
struct Unnested {
  QueryAst query;
  bool single_row = false;  // at most one row for each outer row
  std::shared_ptr<const Relation> rows;
  std::vector<std::string> outer_keys, inner_keys;
};
// Whether a derived table in the FROM of a query, or an arm of a set operation, reads the query with the columns `outer`.
// `ctes_known` says that its common table expressions are in scope. Planned again there, one that is called like the table
// it reads would read itself.
bool PartsReadOuter(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer, bool ctes_known);
// Whether a query reads the outer one, there or in its own clauses.
bool ReadsOuter(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer);
// The same query with those parts planned, each for the outer values that it reads. They are tables now, whose keys
// WHERE compares with columns added to the outer rows. The query is a SELECT then, also if it was a set operation. Its
// common table expressions have to be in scope.
QueryAst PlanPartsForOuter(PlannerState& st, Relation& outer, const QueryAst& query);
// Combines the arms of a set operation. The columns `keys` are in both, and hold the row of a domain that a row belongs
// to. They are not among the columns of the result. LIMIT counts the rows of each, which come in the order of ORDER BY
// only if they are `ordered`.
Relation CombineSetOp(PlannerState& st, const SetOpAst& op, Relation left, Relation right, const std::vector<OrderAst>& order_by,
                      std::optional<uint64_t> limit, uint64_t offset, const std::vector<std::string>& keys = {}, bool ordered = true);
// Calls `replace` for the expressions in a subquery that read only the query with the columns `outer` around it, the
// largest ones first, also in derived tables, set operations and subqueries further in. A name belongs to the nearest
// query that has it. `further_in` says how many subqueries are around the expression inside this one. Returns the
// subquery with what `replace` gives, or null if that is nothing. `unclear` gets those that may read only that query, where
// the columns of a FROM further in are not known yet.
using ReplaceOuter = std::function<std::optional<ExprAst>(const ExprAst&, size_t further_in)>;
using NoteUnclear = std::function<void(const ExprAst&)>;
std::shared_ptr<QueryAst> ReplaceOuterParts(PlannerState& st, const std::shared_ptr<QueryAst>& sub, const std::vector<ColumnRef>& outer,
                                            const ReplaceOuter& replace, const NoteUnclear& unclear = {});
// A subquery whose subqueries read the query with the columns `outer` around it: these columns have their physical names
// in there now. Without such reads it is the same one. Fails for an aggregate that belongs to that query. `lateral` is as
// for OuterScope.
std::shared_ptr<QueryAst> SettleReadsFurtherIn(PlannerState& st, const std::shared_ptr<QueryAst>& sub, const std::vector<ColumnRef>& outer, bool lateral);
// Calls `f` for each column with a physical name in the subqueries of an expression, and puts what it gives in its place.
// Returns whether it gave anything.
using ReplaceColumn = std::function<std::optional<ExprAst>(const ExprAst&)>;
bool MapColumnsFurtherIn(ExprAst& ast, const ReplaceColumn& f);
// Calls `f` for each expression in the clauses of a SELECT that a subquery can stand in, apart from its FROM.
template <class Select, class Orders, class F>
void ForEachClause(Select& sel, Orders& order_by, const F& f) {
  for (auto& it : sel.items) f(it.expr);
  if (sel.where) f(*sel.where);
  for (auto& e : sel.group_by) f(e);
  if (sel.having) f(*sel.having);
  if (sel.qualify) f(*sel.qualify);
  for (auto& e : sel.distinct_on) f(e);
  for (auto& o : order_by) f(o.expr);
}
// The column that a plain column reference names, or null for anything else.
const ColumnRef* PlainColumn(const std::vector<ColumnRef>& columns, const ExprAst& ast);
// The keys that are equal just where `a IS NOT DISTINCT FROM b` is true, for two columns. A join looks up equal keys, and would
// test the condition on every pair of rows. Empty without a column, and for types that have no such keys. Where two inputs have
// an ordinary equality, it is faster to look that up alone and to test the rest.
std::vector<std::pair<ExprAst, ExprAst>> KeysWithNulls(const ExprAst& a, const ColumnRef* column_a, const ExprAst& b, const ColumnRef* column_b);
// Takes the conditions that give such keys out of `conditions`. `left` and `right` find the column of an input that an
// expression is, or give null.
using FindColumn = std::function<const ColumnRef*(const ExprAst&)>;
std::vector<std::pair<ExprAst, ExprAst>> TakeKeysWithNulls(std::vector<ExprAst>& conditions, const FindColumn& left, const FindColumn& right);
// Such a key while it is bound: the column with a value in the place of NULL. The other key tells the two apart.
inline constexpr std::string_view kNullAsValue = "__null_as_value";
BoundVal NullAsValue(BoundVal column);
// Notes that what is added to `rel` from here on is only columns, until its rows change.
void KeepOuterRows(Relation& rel);
Unnested UnnestSubquery(PlannerState& st, Relation& outer, const QueryAst& sub, const OuterReads& reads);
// Joins the value of a subquery with at most one row to each outer row.
ExprAst JoinSingleRow(PlannerState& st, Relation& outer, const Unnested& sub, Position pos);

// Whether `ref` is `left JOIN LATERAL (...)`, possibly with more joins behind the subquery, as in
// `t, LATERAL (...) l LEFT JOIN x ON ...`, where the comma binds last.
bool IsLateralJoin(const TableRefAst& ref);
bool HasLateral(const TableRefAst& ref);  // anywhere in this FROM clause
// The conjuncts of WHERE, given the columns that FROM provides.
using WhereConjuncts = std::function<std::vector<ExprAst>(const std::vector<ColumnRef>&)>;
// A LATERAL subquery that tests some of the conditions `where` on its columns itself. Each one that moved comes with the
// numbers of the columns that it reads, in their order. The tables to its left have the columns `left`. A name can still
// turn out to mean the column of another table once all of them are known. Then the condition must not move.
struct LateralConditions {
  struct Moved {
    ExprAst condition;
    std::vector<size_t> reads;
  };
  std::shared_ptr<QueryAst> subquery;
  std::vector<Moved> moved;
};
LateralConditions MoveConditionsInto(PlannerState& st, const TableRefAst& lateral, const std::vector<ColumnRef>& left, const WhereConjuncts& where);
// Plans such a join. A part of `where` that only reads `left` applies before the subquery is planned.
Relation PlanLateralJoin(PlannerState& st, const TableRefAst& join, const WhereConjuncts& where);
// Plans FROM and its WHERE. With `remember_joins`, conditions that come later can go below inner joins, as with PlanFromClause.
Relation PlanFromWhere(PlannerState& st, const TableRefAst& from, const WhereConjuncts& where, bool remember_joins = false);

// Fails if a function in FROM is written with a schema that is not the session's own.
void CheckTableFunctionSchema(PlannerState& st, const TableRefAst& ref);
// While it lives, the expressions that are bound can call unnest, and the calls go to `calls`. With null
// they cannot. (These are in unnest_calls.cc.)
class UnnestScope {
 public:
  UnnestScope(PlannerState& st, std::vector<UnnestCall>* calls)
      : st_(st), before_(std::exchange(st.unnest_calls, calls)) {}
  ~UnnestScope() { st_.unnest_calls = before_; }
  UnnestScope(const UnnestScope&) = delete;
  UnnestScope& operator=(const UnnestScope&) = delete;

 private:
  PlannerState& st_;
  std::vector<UnnestCall>* before_;
};
BoundVal BindUnnestCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                        std::vector<WindowBinding>* windows);
// Gives `rel` a row for each element of the lists, side by side, and the columns of the calls.
// A row of the domain `rows`, if there is one, can have any number of rows then.
void ApplyUnnestCalls(Relation& rel, std::vector<UnnestCall> calls, DomainRows* rows);
// Whether this is unnest(...) in FROM.
bool IsUnnest(const TableRefAst& ref);
// The name of the function that the statement has for such a table: unnest, range or generate_series.
std::string UnnestName(const TableRefAst& ref);
// The rows of `left` with the columns of unnest(...) beside them. `keep_empty` is for a LEFT JOIN.
Relation PlanUnnest(PlannerState& st, const TableRefAst& ref, Relation left, bool keep_empty);
// Plans a join whose right side is, or starts with, `unnest`. Conditions for the result go to `above`.
Relation PlanUnnestJoin(PlannerState& st, const TableRefAst& join, const TableRefAst& unnest, Relation left,
                        std::vector<ExprAst>& above);
// A table that is planned already, and `ref` with its first table replaced by another one.
std::shared_ptr<TableRefAst> PlannedTable(Relation rel, Position pos);
// The result of SUMMARIZE over these rows.
Relation PlanSummary(PlannerState& st, Relation rows, Position pos);
std::shared_ptr<TableRefAst> WithFirstTable(const TableRefAst& ref, std::shared_ptr<TableRefAst> table);

// range and generate_series in FROM, or nullopt for another table function (series.cc).
std::optional<Relation> PlanSeries(PlannerState& st, const TableRefAst& ref);
// The same two as functions that make a list, or nullopt for another one. As __range and __generate_series they come from
// FROM with columns, where a step of zero is an error.
std::optional<BoundVal> BindSeriesList(PlannerState& st, const std::string& name, const ExprAst& ast, const std::vector<ColumnRef>& cols,
                                       GroupEnv* group_env, std::vector<WindowBinding>* windows);

// Helper to coerce BoundVal to target type (handling untyped NULL and string/date literals).
BoundVal CoerceTo(PlannerState& st, BoundVal val, Type target, Position pos, const std::shared_ptr<const Untyped>& open = nullptr);
BoundVal ElementOf(const BoundVal& list, Expr value);
// The value itself instead of an expression of constants. One that fails stays, to fail when its row is read.
BoundVal FoldConstantVal(PlannerState& st, BoundVal val);
// The literal of a nested value that is constant, for TableOfLiterals.
std::optional<Expr> FoldNestedVal(PlannerState& st, const BoundVal& val);
// Whether a quoted string takes this type without a CAST.
bool QuotedStringCoercesTo(const Type& t);
bool IsQuotedStringLiteral(const BoundVal& v);
Type WithQuotedLiteral(const std::optional<Type>& typed, const BoundVal& quoted, Position pos);

// Helper to resolve common type of two BoundVals (handling untyped NULL).
std::pair<BoundVal, BoundVal> UnifyPair(PlannerState& st, BoundVal a, BoundVal b, Position pos);
// The common type of values such as the arms of a CASE, or nothing if all are a bare NULL.
// `untyped` receives the parts of the result that still have no type.
std::optional<Type> CommonResultType(std::span<const std::pair<const BoundVal*, Position>> vals,
                                     std::shared_ptr<const Untyped>* untyped = nullptr);
// `open`: the parts of `target` that nothing has decided yet. They say nothing about a parameter.
BoundVal CastTo(PlannerState& st, BoundVal val, Type target, Position pos, bool try_cast, const std::shared_ptr<const Untyped>& open = nullptr);
// The parameters among the parts without a type get the types that these have in `type`. Not those in parts that are still `open`.
void RecordUntypedParams(PlannerState& st, const std::shared_ptr<const Untyped>& untyped, const Type& type, const std::shared_ptr<const Untyped>& open = nullptr);

// Helper to determine the Quixote output type of a bound expression on a given column scope.
// Those of `cols` that `expr` reads, to bind it alone. A wide table has thousands, and a query can have an expression for each. Few are all there.
Schema ColumnsFor(const std::vector<ColumnRef>& cols, const Expr& expr);
Type InferExprType(const std::vector<ColumnRef>& cols, const Expr& expr);

}  // namespace quixote::sql
