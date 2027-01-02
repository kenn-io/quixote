// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/value.h"
#include "place.h"
#include "stack_guard.h"

namespace quixote::sql {

// The text of a statement, of a script, or of the query of a view. The syntax tree points into it, and so do the places of
// errors.
struct Position;
class SqlText : public detail::SourceText {
 public:
  explicit SqlText(std::string sql, std::string view = {}) : sql_(std::move(sql)), view_(std::move(view)) {}
  const std::string& sql() const noexcept { return sql_; }
  // The number of the line, from 1, that the byte `offset` is in.
  size_t Line(size_t offset) const;
  // The character `column` of a line, both from 1, for a language that counts them itself.
  Position At(size_t line, size_t column) const;
  // The error, and below it the line with a mark at the place. Of a long line, only the part around it.
  std::string Describe(uint64_t at, const std::string& message) const override;
  bool Describes(std::string_view message) const override;
  void ReadAs(const std::string& name) const override;

 private:
  const std::string sql_;
  const std::string view_;  // its name, or empty
  mutable std::mutex mutex_;
  mutable std::string read_as_;
  mutable bool several_names_ = false;  // Then an error cannot tell which reader runs.
};

struct Position {
  size_t offset = 0;
  const SqlText* text = nullptr;  // Without one, nobody wrote this.
};

[[noreturn]] void Fail(Position pos, std::string message, ErrorCode code = ErrorCode::Invalid);
bool NamesPlace(const EngineError& error);  // Whether its message begins with a place.
// The text of an error with `more` at the end of its message. The line that it may show stays below that.
std::string AddToMessage(std::string error, const std::string& more);
// For the values that expressions from there compute. Nothing for the first place of a text: no expression begins there, but
// ones that nobody wrote can have it.
detail::Place PlaceOf(Position pos);

// The tallest expression tree the recursive binder accepts: 1000 chained operators,
// DuckDB's default max_expression_depth, have height 1001.
inline constexpr uint32_t kMaxAstDepth = 1001;
// The most levels in a whole statement, whatever they are: expressions, joins, set operations
// and subqueries.
inline constexpr uint32_t kMaxNesting = 2000;
struct ExprAst;
struct TableRefAst;
struct QueryAst;
// Joins the terms of a long AND or OR, both associative, into a tree of little depth.
ExprAst CombineTerms(std::string_view op, std::vector<ExprAst> terms);
// Sets `nesting` from the parts of a node, which have theirs. Fails when the statement would
// be too deep for the stack that is left, so that walking or copying it is safe. Destroying it
// takes little stack at any depth: TreePtr and ExprList do that in a loop.
void SetNesting(ExprAst& expr);
void SetNesting(TableRefAst& table);
void SetNesting(QueryAst& query);

struct WindowAst;
struct Relation;
struct OnScope;

enum class ExprKind : uint8_t {
  Column,
  Outer,  // set only by the planner: a column of the outer query, by `physical`, constant within the subquery
  Star,
  Number,
  String,
  Boolean,
  Null,
  Date,
  Timestamp,
  Interval,
  Decimal,
  Param,
  Unary,
  Binary,
  IsNull,
  IsBool,
  Between,
  Like,
  InList,
  InSubquery,
  QuantifiedSubquery,
  Exists,
  ScalarSubquery,
  Case,
  Cast,
  Call,
  Subscript,
  Tuple,
  // The name that a lambda or a list comprehension gives an element, or the place of the element. Set by the parser, so nobody
  // takes it for a column. `param_index` tells it apart from those of others around it: see Parser::MakeListApply.
  Element,
};

// The arguments of an expression. Deep ones are destroyed in a loop.
struct ExprList : std::vector<ExprAst> {
  ExprList() noexcept;
  ExprList(std::vector<ExprAst> list) noexcept;
  ExprList(std::initializer_list<ExprAst> list);
  ExprList(const ExprList&);
  ExprList(ExprList&&) noexcept;
  ExprList& operator=(const ExprList&);
  ExprList& operator=(ExprList&&) noexcept;
  ~ExprList();

 private:
  void ReleaseDeep() noexcept;  // the arguments of its elements that are deep trees
};

struct ExprAst {
  ExprKind kind = ExprKind::Null;
  Position pos{};
  std::string text;           // identifier / op / literal / function / type name / interval unit
  std::string qualifier;      // table qualifier for Column / Star
  std::string extra;          // ESCAPE char for LIKE, or the count of an Interval
  std::string_view spelling;  // original source slice for default output labels
  bool flag = false;          // negated (IsNull/Between/Like/In/Exists), distinct (Call), non-integer (Number), try (Cast), bool val
  bool flag2 = false;         // symmetric (Between), ilike (Like), expected_bool (IsBool), fixed-point decimal (Number), IGNORE NULLS (Call)
  int64_t param_index = 0;    // 1-based parameter index for Param
  ExprList args;
  // For an aggregate with an ORDER BY of its own, one digit for each ordering expression at
  // the end of args: 1 for DESC plus 2 for NULLS FIRST.
  std::string order_flags;
  // struct_pack(name := value, ...): one entry for each of args, empty for an unnamed one.
  // Kept here because a planner step may replace any argument with another expression.
  std::vector<std::string> arg_names;
  detail::TreePtr<ExprAst> filter;  // aggregate FILTER (WHERE ...)
  detail::TreePtr<WindowAst> window;
  detail::TreePtr<QueryAst> subquery;
  // Internal physical column binding set during star expansion or decorrelation.
  std::string physical;
  // Set by the planner on a condition that follows from an OR, which still holds further up. See PlaceConditions.
  bool follows = false;
  // Set by the parser on a call: the session has an aggregate function of the host by this name.
  bool host_aggregate = false;
  // A Cast node built by the planner with its target type already resolved.
  std::shared_ptr<const Type> resolved_type;
  // Subtree height tracked during parsing to bound recursive traversals and destruction.
  uint32_t ast_depth = 1;
  uint32_t nesting = 1;  // the same, through subqueries and every other part
};

inline ExprList::ExprList() noexcept = default;
inline ExprList::ExprList(std::vector<ExprAst> list) noexcept : std::vector<ExprAst>(std::move(list)) {}
inline ExprList::ExprList(std::initializer_list<ExprAst> list) : std::vector<ExprAst>(list) {}
inline ExprList::ExprList(const ExprList&) = default;
inline ExprList::ExprList(ExprList&&) noexcept = default;
inline ExprList& ExprList::operator=(const ExprList&) = default;
inline ExprList& ExprList::operator=(ExprList&&) noexcept = default;
inline ExprList::~ExprList() {
  if (!empty()) ReleaseDeep();
}

// A node without its parts.
inline ExprAst Node(ExprKind kind, Position pos, std::string text = {}) {
  ExprAst out;
  out.kind = kind;
  out.pos = pos;
  out.text = std::move(text);
  return out;
}
// A column of the plan by its physical name, which is its text too.
inline ExprAst PhysicalColumn(const std::string& physical, Position pos) {
  auto out = Node(ExprKind::Column, pos, physical);
  out.physical = physical;
  return out;
}

struct OrderAst {
  ExprAst expr;  // a Star is ORDER BY ALL, always the only entry
  bool descending = false;
  bool nulls_first = false;  // Default NULLS LAST for both ASC and DESC (DuckDB/Quixote).
};

struct FrameBoundAst {
  enum Kind : uint8_t { UnboundedPreceding, Preceding, CurrentRow, Following, UnboundedFollowing };
  Position pos{};
  Kind kind = CurrentRow;
  std::optional<ExprAst> offset;  // for Preceding and Following
};

struct FrameAst {
  WindowFrame::Unit unit = WindowFrame::Unit::Range;
  FrameBoundAst start, end;
  WindowFrame::Exclude exclude = WindowFrame::Exclude::None;
};

struct WindowAst {
  Position pos{};
  std::string ref_name;  // optional named window reference (OVER w or OVER (w ...))
  bool extends_ref = false;  // OVER (w ...) starts a new definition; OVER w uses the named one as it is
  std::vector<ExprAst> partition_by;
  std::vector<OrderAst> order_by;
  std::optional<FrameAst> frame;
};

struct NamedWindowAst {
  Position pos{};
  std::string name;
  WindowAst spec;
};

struct SelectItemAst {
  ExprAst expr;
  std::string alias;
  // Set only by the planner, for an item without an alias whose expression it has replaced: the name of the output, which
  // came from the text. Unlike an alias, no clause of the same SELECT can mean the item by it.
  std::string label;
  // For a star: * EXCLUDE (column, ...) REPLACE (expression AS name, ...). The
  // expressions are the star's args, where every walk over the tree finds them.
  std::vector<ExprAst> exclude;
  std::vector<std::string> replace;
};

enum class TableRefKind : uint8_t {
  Table, Subquery,
  Summary,  // SUMMARIZE: a row for each column of `subquery`, or of the table in `left`, which can have columns that cannot be read
  TableFunc, Join
};

struct TableRefAst {
  TableRefKind kind = TableRefKind::Table;
  Position pos{};
  std::string catalog;
  std::string schema;
  std::string name;
  std::string alias;
  std::vector<std::string> column_aliases;
  detail::TreePtr<QueryAst> subquery;
  bool lateral = false;  // the subquery, or the list of unnest, can read the tables to its left
  bool with_ordinality = false;  // unnest(...) WITH ORDINALITY
  // The name of an unnest that was written as range(...) or generate_series(...). Otherwise empty.
  std::string series;
  bool parenthesized = false;  // (SELECT ...) LIMIT ...: the subquery is the query itself, not a table
  std::vector<ExprAst> func_args;
  // f(value, name => value): one entry for each of func_args up to the last named one, without text for a
  // value by position. Empty if no argument has a name.
  struct ArgNameAst {
    std::string text;
    Position pos{};
  };
  std::vector<ArgNameAst> arg_names;
  // AT (VERSION => value) or AT (TIMESTAMP => value) behind the name of a table: the value, or nothing.
  std::vector<ExprAst> at;
  bool at_time = false;
  // For Join:
  detail::TreePtr<TableRefAst> left;
  detail::TreePtr<TableRefAst> right;
  JoinType join_type = JoinType::Inner;
  bool comma_join = false;
  bool asof = false;  // each row meets at most one of the other table, the nearest one in time
  std::optional<ExprAst> on;
  std::vector<std::string> using_cols;
  bool natural = false;  // USING every column name both inputs have, known once they are planned
  uint32_t ast_depth = 1;
  uint32_t nesting = 1;
  // Set only by the planner: rows that are planned already.
  std::shared_ptr<const Relation> planned;
};

struct CteAst {
  std::string name;
  std::vector<std::string> column_aliases;
  detail::TreePtr<QueryAst> query;
  Position pos{};
  bool recursive = false;  // after WITH RECURSIVE, whether or not it reads itself
};

enum class SetOpKind : uint8_t { Union, UnionAll, Intersect, IntersectAll, Except, ExceptAll };

struct SelectAst {
  Position pos{};
  bool distinct = false;
  std::vector<ExprAst> distinct_on;
  std::vector<SelectItemAst> items;
  detail::TreePtr<TableRefAst> from;  // nullptr for SELECT without FROM
  std::optional<ExprAst> where;
  std::vector<ExprAst> group_by;
  bool group_by_all = false;
  // Non-empty when GROUP BY uses ROLLUP, CUBE, GROUPING SETS, or ().
  // Each inner vector is one grouping set (empty vector = grand-total set).
  std::vector<std::vector<ExprAst>> grouping_sets;
  std::optional<ExprAst> having;
  std::vector<NamedWindowAst> windows;
  std::optional<ExprAst> qualify;
};

struct SetOpAst {
  SetOpKind kind = SetOpKind::UnionAll;
  detail::TreePtr<QueryAst> left;
  detail::TreePtr<QueryAst> right;
  Position pos{};
  bool by_name = false;  // UNION [ALL] BY NAME: columns pair by name, not by position
};

struct ValuesAst {
  Position pos{};
  std::vector<std::vector<ExprAst>> rows;
};

struct QueryAst {
  Position pos{};
  std::vector<CteAst> ctes;
  std::variant<SelectAst, SetOpAst, ValuesAst> body;
  std::vector<OrderAst> order_by;
  std::optional<uint64_t> limit;
  uint64_t offset = 0;
  uint32_t ast_depth = 1;
  uint32_t nesting = 1;
  std::shared_ptr<const OnScope> on_scope;  // set only by the planner, for a subquery in ON
};

// Calls `visit` for each part of an expression, a table or a query that has parts itself: an ExprAst, a TableRefAst or a
// QueryAst. None is left out, wherever it stands.
template <class Visit>
struct AstParts {
  const Visit& visit;
  void operator()(const ExprAst& expr) const { visit(expr); }
  void operator()(const TableRefAst& table) const { visit(table); }
  void operator()(const QueryAst& query) const { visit(query); }
  void operator()(const OrderAst& order) const { visit(order.expr); }
  void operator()(const SelectItemAst& item) const { visit(item.expr); }
  void operator()(const NamedWindowAst& window) const { (*this)(window.spec); }
  void operator()(const CteAst& cte) const { (*this)(cte.query); }
  void operator()(const WindowAst& window) const {
    All(window.partition_by, window.order_by);
    if (window.frame) All(window.frame->start.offset, window.frame->end.offset);
  }
  void operator()(const SetOpAst& set) const { All(set.left, set.right); }
  void operator()(const ValuesAst& values) const { (*this)(values.rows); }
  void operator()(const SelectAst& select) const {
    All(select.distinct_on, select.items, select.from, select.where, select.group_by, select.grouping_sets, select.having, select.windows,
        select.qualify);
  }
  template <class T> void operator()(const std::vector<T>& parts) const { for (const auto& part : parts) (*this)(part); }
  template <class T> void operator()(const std::shared_ptr<T>& part) const { if (part) (*this)(*part); }
  template <class T> void operator()(const std::optional<T>& part) const { if (part) (*this)(*part); }
  template <class... T> void All(const T&... parts) const { ((*this)(parts), ...); }
};
template <class Visit>
void ForEachPartOf(const ExprAst& expr, const Visit& visit) {
  AstParts<Visit>{visit}.All(expr.args, expr.filter, expr.window, expr.subquery);
}
template <class Visit>
void ForEachPartOf(const TableRefAst& table, const Visit& visit) {
  AstParts<Visit>{visit}.All(table.left, table.right, table.on, table.subquery, table.func_args, table.at);
}
template <class Visit>
void ForEachPartOf(const QueryAst& query, const Visit& visit) {
  AstParts<Visit>{visit}.All(query.ctes, query.order_by);
  std::visit(AstParts<Visit>{visit}, query.body);
}

struct ExplainAst {
  Position pos{};
  bool analyze = false;
  std::shared_ptr<QueryAst> query;
};

struct CreateViewAst {
  Position pos{};
  bool or_replace = false;
  bool temporary = false;
  bool if_not_exists = false;
  std::string catalog, schema, name;
  std::vector<std::string> columns;
  std::string query_sql;
  std::shared_ptr<QueryAst> query;
};

struct DropViewAst {
  Position pos{};
  bool if_exists = false;
  std::string catalog, schema, name;
};

// One column of CREATE TABLE name (column type [NULL | NOT NULL], ...).
struct ColumnDefAst {
  Position pos{};
  std::string name;
  ExprAst type;  // a Cast node whose text and arguments spell the SQL type
  bool not_null = false;
};

// CREATE TABLE ... AS query, or CREATE TABLE ... (columns) when query is null.
struct CreateTableAsAst {
  Position pos{};
  bool or_replace = false;
  bool temporary = false;
  bool if_not_exists = false;
  std::string catalog, schema, name;
  std::shared_ptr<QueryAst> query;
  std::vector<ColumnDefAst> columns;
};

// DELETE FROM name [WHERE condition]
struct DeleteAst {
  Position pos{};
  std::string catalog, schema, name;
  std::optional<ExprAst> where;
};

// UPDATE name SET column = value, ... [WHERE condition]
struct UpdateAst {
  Position pos{};
  std::string catalog, schema, name;
  std::vector<std::pair<std::string, ExprAst>> assignments;
  std::optional<ExprAst> where;
};

struct InsertAst {
  Position pos{};
  std::string catalog, schema, name;
  std::vector<std::string> columns;  // empty: every column of the table, in order
  std::shared_ptr<QueryAst> query;
};

// One WHEN clause of MERGE.
struct MergeClauseAst {
  // The rows of the source that match one of the target, those that match none, and the rows of the target
  // that no row of the source matches.
  enum class Rows : uint8_t { Matched, NotMatched, NotMatchedBySource };
  enum class Action : uint8_t { Nothing, Update, Delete, Insert };
  Position pos{};
  Rows rows = Rows::Matched;
  std::optional<ExprAst> condition;
  Action action = Action::Nothing;
  std::vector<std::pair<std::string, ExprAst>> assignments;  // of UPDATE
  std::vector<std::string> columns;                          // of INSERT; empty: every column, in order
  std::vector<ExprAst> values;
};

// MERGE INTO name [[AS] alias] USING source ON condition WHEN ... THEN ...
struct MergeAst {
  Position pos{};
  std::string catalog, schema, name;
  std::string alias;  // the name, if the statement gives no other
  detail::TreePtr<TableRefAst> source;
  ExprAst on;
  std::vector<MergeClauseAst> clauses;
};

struct DropTableAst {
  Position pos{};
  bool if_exists = false;
  std::string catalog, schema, name;
};

// ALTER TABLE name ADD PRIMARY KEY (column, ...) NOT ENFORCED
struct AlterTableAst {
  Position pos{};
  std::string catalog, schema, name;
  std::vector<std::string> primary_key;
};

struct CopyAst {
  Position pos{};
  std::shared_ptr<QueryAst> query;
  std::string path;
  std::string format = "parquet";
  std::string compression;  // Empty: the format's default.
  std::optional<int> compression_level;
  bool overwrite = true;
  std::vector<std::string> bloom_filter_columns;
  std::optional<double> bloom_filter_false_positive_ratio;
  std::optional<uint32_t> bloom_filter_max_bytes;
};

struct ShowTablesAst {
  Position pos{};
  std::string scope_first;
  std::string scope_second;
};

struct DescribeAst {
  Position pos{};
  std::string catalog, schema, name;
  std::shared_ptr<QueryAst> query;
};

using StatementBody = std::variant<
    QueryAst,
    ExplainAst,
    CreateViewAst,
    DropViewAst,
    CreateTableAsAst,
    DropTableAst,
    AlterTableAst,
    CopyAst,
    ShowTablesAst,
    DescribeAst,
    InsertAst,
    DeleteAst,
    UpdateAst,
    MergeAst>;

// What stands after LIMIT, OFFSET or FETCH, if it is not a plain number: a parameter or another constant expression.
struct OpenLimit {
  std::shared_ptr<const ExprAst> value;
  const char* clause = "";
};
// The numbers for them, in the same order. None is NULL, which means no limit.
using LimitValues = std::vector<std::optional<uint64_t>>;

struct StatementAst {
  StatementBody body;
  size_t param_count = 0;
  bool numbered_params = false;
  std::shared_ptr<const SqlText> text;  // which `body` points into. That of a whole script for each of its statements
  std::string_view source_text;         // the part of it that is this statement
  Position source_pos{};
  // If there are any, the queries of `body` lack these limits. The planner parses the text again with the values.
  std::vector<OpenLimit> open_limits;
};

// Whether a name in lower case is one of the host's aggregate functions. Empty if there are none.
using HostAggregateNames = std::function<bool(const std::string&)>;
StatementAst ParseStatement(std::string_view sql, HostAggregateNames host_aggregates = {});
StatementAst ParseStatement(std::shared_ptr<const SqlText> text, HostAggregateNames host_aggregates);
// The same statement with these limits.
StatementAst ParseAgain(const StatementAst& statement, HostAggregateNames host_aggregates, const LimitValues& limits);
std::vector<StatementAst> ParseScript(std::string_view script, HostAggregateNames host_aggregates = {});

// The most expression nodes a GROUP BY may expand to before ParseStatement
// rejects it, well above any real query. The parser snapshots this on the
// thread that parses; tests lower it there to reach the rejection with small
// inputs instead of copying a million nodes.
inline thread_local size_t sql_max_grouping_nodes = size_t{1} << 20;

// Whether PlanStatement() gives a query for it, whose rows can come as a stream. All others need ExecuteStatement().
inline bool ProducesRows(const StatementAst& statement) {
  const auto* const explain = std::get_if<ExplainAst>(&statement.body);
  return std::holds_alternative<QueryAst>(statement.body) || std::holds_alternative<ShowTablesAst>(statement.body) ||
         std::holds_alternative<DescribeAst>(statement.body) || (explain && !explain->analyze);
}

// Prepared parameter binding (used by ADBC prepared statements).
struct BoundParam {
  Type type = Type::Int32;
  bool is_null = true;
  int64_t int_val = 0;
  uint64_t uint_val = 0;
  double float_val = 0.0;
  float float32_val = 0.0f;
  bool bool_val = false;
  std::string text_val;
  std::string decimal_str;
  // Nobody has given a value yet, and is_null only stands in for one. A host must not see it as NULL.
  bool unknown = false;
};

// Fallback lookup for unqualified table names not found in CTEs, per-call
// tables, or the session catalog (used by Python caller-scope lookup).
using TableResolver = std::function<std::optional<Query>(std::string_view)>;

Query PlanStatement(const Session& session, const StatementAst& stmt,
                    const std::map<std::string, Query>& tables,
                    const std::vector<BoundParam>& params = {},
                    const TableResolver& resolver = {},
                    std::optional<int64_t> statement_time_us = std::nullopt);

// The values that a caller gives for the parameters of one statement, in the order of `?` or by the numbers of `$1`. None
// is a NULL without a type: it gets the one that the statement expects.
using ParamValues = std::vector<std::optional<Value>>;

// The same for the text of a statement. Parsing is part of the statement, for a cancel.
Query PlanText(const Session& session, std::string_view text, const std::map<std::string, Query>& tables,
               const TableResolver& resolver = {}, const ParamValues& params = {});

SqlExecutionResult ExecuteStatement(Session& session, const StatementAst& stmt,
                                    const std::map<std::string, Query>& tables,
                                    const ExecutionOptions& options,
                                    const std::vector<BoundParam>& params = {},
                                    const std::function<bool()>& cancelled = {},
                                    const TableResolver& resolver = {},
                                    std::optional<int64_t> statement_time_us = std::nullopt);

// Runs the statements one after the other, each of which commits on its own. Returns the result of the last. Only a
// single statement can have parameters.
SqlExecutionResult ExecuteScript(Session& session, std::string_view text, const std::map<std::string, Query>& tables,
                                 const ExecutionOptions& options, const TableResolver& resolver = {}, const ParamValues& params = {});

// EXPLAIN ANALYZE in two parts, for callers that run the profiled query as their
// own stream: the query an EXPLAIN statement describes, and the one-row "plan"
// table reporting it with the profile of its run, which had these options.
Query PlanExplained(const Session& session, const StatementAst& stmt,
                    const std::map<std::string, Query>& tables,
                    const std::vector<BoundParam>& params = {},
                    const TableResolver& resolver = {});
Table ExplainAnalyzeResult(const Query& planned, const std::optional<QueryProfile>& profile, const ExecutionOptions& options = {});

// Inspect expected parameter types from a parsed statement where inferable.
// Unknown/unconstrained placeholders return std::nullopt (mapped to Arrow NullType in ADBC).
std::vector<std::optional<Type>> InferParameterTypes(
    const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables = {},
    const std::vector<std::optional<BoundParam>>* known_params = nullptr);
// Gives each NULL of `params` that has no type yet the one that the statement expects, or INTEGER if it says nothing.
void InferNullTypes(const Session& session, const StatementAst& stmt, const std::vector<bool>& untyped,
                    std::vector<BoundParam>& params);
// Plans a statement without running it, so errors such as a missing table or column
// surface; DDL and DML do not take effect.
// With bound values, plans with them; otherwise infers parameter types from their uses.
void ValidateStatement(const Session& session, const StatementAst& stmt, const std::vector<BoundParam>& params = {});
std::vector<std::optional<Type>> PlanForTypes(
    const Session& session, const StatementAst& stmt,
    const std::map<std::string, Query>& tables,
    const std::vector<BoundParam>& params,
    const std::vector<std::optional<BoundParam>>* known_params = nullptr);

}  // namespace quixote::sql
