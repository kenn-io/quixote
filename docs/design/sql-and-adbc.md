---
type: Explanation
title: "SQL frontend and ADBC 1.1 API design"
description: "Design an analytical SQL frontend and ADBC 1.1 driver for Quixote."
generated: { by: claude-code/claude-opus-5-6, at: "2026-12-23T16:34:00Z" }
---

# SQL frontend and ADBC 1.1 API design

Decision target: add a self-contained C++20 analytical SQL frontend and an
Arrow Database Connectivity (ADBC) 1.1 C/Python driver to Quixote while
preserving the core library boundaries in [engine.md](engine.md).

Revised after Astra xhigh design review (incorporating all 6 blocking findings,
core engine prerequisite refinements, TPC-H verification gates, and ADBC 1.1
ABI/lifetime contracts).

## Scope and boundaries

Quixote keeps its static PIC library split. Core execution stays free of
`libarrow`, `libparquet`, Python, Thrift, Zstd, and oneTBB link dependencies.

| Component | Target | Depends on | Responsibility |
| --- | --- | --- | --- |
| Core + SQL | `Quixote::core` | `Quixote::thread_pool`, `Threads::Threads` | Typed plans, catalog, SQL lexer/parser/binder/planner, decorrelation, `Session::Sql`, `Session::Execute` |
| Parquet SQL hook | `Quixote::parquet` | `Quixote::core`, private static Zstd | `RegisterParquet`, `EnableParquetSql` (`read_parquet`, `COPY ... TO ... (FORMAT PARQUET)`) |
| Arrow interchange | `Quixote::interchange` | `Quixote::core`, private nanoarrow 0.9.0 | Arrow C Data and C Stream import/export |
| ADBC 1.1 static | `Quixote::adbc` | `Quixote::interchange`, optional `Quixote::parquet` | ADBC 1.1 C driver implementation (`QuixoteAdbcDriverInit`) |
| ADBC 1.1 shared | `quixote_adbc_shared` (`libquixote_adbc.{so,dylib}`) | `Quixote::adbc`, optional `Quixote::parquet` | Dynamically loadable ADBC driver exporting only `AdbcDriverInit` and `QuixoteAdbcDriverInit`, with zero `libarrow` or `libpython` dependency |
| Python package | `quixote._native`, `quixote.adbc` | `Quixote::interchange`, `Quixote::parquet`, `Quixote::adbc` | `session.sql`, `session.execute`, `session.register`, `quixote.adbc.driver_path()`, `quixote.adbc.connect()` |

Core SQL does not link `Quixote::parquet`. Instead, `Session` holds an optional
`ParquetSqlHooks` callback struct (scan single/multiple paths and write Parquet).
`quixote::EnableParquetSql(Session&)` in `Quixote::parquet` installs those hooks
explicitly in every artifact that links Parquet (Python `_native`, ADBC driver
when built with Parquet, and C++ callers). Core-only builds reject `read_parquet`
and Parquet `COPY` with `ErrorCode::NotImplemented`.

## Part 1: Minimal core engine additions

### 1.1 Typed NULL literal (`LitNull` / `Op::TypedNull`)

Add `QUIXOTE_EXPORT Expr LitNull(Type type)` in `include/quixote/expression.h`
(and `quixote.lit_null(type)` in Python, preserving rejection of untyped
`lit(None)`).

- `Op::TypedNull` produces a nullable constant vector of `type` with all validity
  bits cleared across all 23 scalar and nested types.
- Implement childless paths in both `Evaluate` (`src/kernels.cc`) and fused
  visitors (`src/kernels_visit.h`), plus valid zero-filled/correctly sized nested
  materialization (`src/nested.cc`) for null structs, lists, maps, and byte-offset
  strings/binaries.
- `Cast(TypedNull(A), B)` folds to `TypedNull(B)` when `A -> B` is a valid cast.
- SQL keeps unresolved `NULL` distinct from explicitly typed `NULL`, binding the
  expected operand type before grouping replacement, function matching, and
  `CASE` or set-operation unification. Bare `SELECT NULL` uses nullable `Int32`.

### 1.2 Native Decimal128 grouping and distinct keys

`GroupState` (`src/grouping.h:49`, `src/kernels_group.cc`) already classifies
`TypeId::Decimal128` as `InternedGroupKey`, interns full `Int128` bytes, remaps
IDs on merge, serializes key bytes on spill, and materializes them back on
output.

- Remove the `Decimal128` rejection in `BindGroupBy` (`src/expression.cc:1008`).
- Add focused tests covering mixed text/decimal keys, 4/8/16-byte input lanes,
  negative values, high 64-bit values, NULLs, ordinary aggregates (`SUM`/`AVG`/
  `MIN`/`MAX`/`COUNT`), `COUNT(DISTINCT)`, and forced spill.

### 1.3 Single-evaluation `BETWEEN` and expression `IN`

- Add `Op::Between` (`left` = probe, `right` = low, `otherwise` = high,
  `value` = symmetric flag) and `Op::InExprs` (`left` = probe, `fields` =
  candidate expressions) in `src/expression.h` / `src/expression.cc` /
  `src/kernels.cc` / `src/expr_ops.cc`.
- Evaluate `probe` once per active row under the current selection and carry
  per-row errors in the output error bitmap (matching `IfElse` arm-selection
  error handling so failing expressions on unselected `CASE` arms never abort
  the batch).
- Preserve exact SQL three-valued logic (`1 BETWEEN NULL AND 0` -> `false`,
  `2 IN (NULL, 2)` -> `true`, `2 IN (NULL, 3)` -> `NULL`, reversed `SYMMETRIC`
  bounds).
- Keep `Expr::IsIn` for constant scalar membership lists so Parquet pruning and
  short-string/sorted fast paths remain intact.

### 1.4 Scalar subquery cardinality guard (`SingleRow` stage and `Op::Assert`)

- Add an internal `BoundPlan::single_row` cardinality-changing stage (handled
  explicitly in `pipeline.cc`, `expression.cc` stage boundaries, `shared_subplan.cc`,
  and `query.cc` Explain):
  - Must observe upstream EOF before publishing a row.
  - Buffers at most 1 row in budgeted storage; detects a 2nd row across batches
    or contexts and throws `EngineError(ErrorCode::Invalid, "scalar subquery returned more than one row")`,
    cancelling and draining upstream stages cleanly.
  - On EOF with 0 rows, emits 1 row with all fields NULL (all output fields
    marked nullable).
  - Acts as a stage boundary like `Limit` / `Sort` so projection rebuilding,
    identity elision, and limit pushdown never bypass it.
- Add internal `Op::Assert` (`left` = boolean condition, `text` = error message)
  that records per-row failures (throwing at batch boundary when selected/materialized,
  respecting `CASE` arm guards) for correlated non-aggregate scalar cardinality
  checks (`count(*) <= 1`) restricted to demanded keys.

## Part 2: Catalog ownership and lifecycle

### 2.1 Session-independent database catalog vs session-local registry

`QueryData` holds a strong `SessionBinding` (`SessionState` + `Runtime`).
Therefore a database-wide catalog MUST NEVER store `Query` objects.

- **Shared `DatabaseCatalog`** (thread-safe, owned by `AdbcDatabase` or standalone
  for multi-connection ADBC; stores ONLY session-independent entries):
  - `TableEntry { Table data; }` (immutable `quixote::Table`, no `SessionBinding`)
  - `ParquetEntry { std::vector<std::string> paths; Schema schema; }` (re-creates
    `ScanParquet` bound to the querying `Session`)
  - `ViewEntry { std::string sql; std::vector<std::string> column_aliases; Schema schema; }`
    (re-binds against the database/session catalog in the querying `Session`;
    caller per-call `tables` map does NOT shadow persistent view dependencies)
- **Session-local catalog** (on `SessionState`, mutex-protected):
  - Stores temporary/session `TableEntry`, `ParquetEntry`, `ViewEntry`, plus
    optional C++ `QueryEntry { Query query; }` for `Session::RegisterQuery`.
  - `Session::Close()` and `~Session()` swap out and clear the session-local
    catalog outside locks, breaking any `SessionState -> QueryData -> SessionState`
    reference cycle.
  - Registering a one-shot `BatchSource` query exposes a one-shot relation (first
    execution claims it; subsequent execution fails with `Invalid`). Materialize
    into a `Table` (as ADBC bulk ingest does), or register
    `FromSource(schema, open)`, for reusable catalog tables. An execution opens
    the latter at most once, because rewrites that read a registered query twice
    expect the same rows.
- **Versions and snapshots**: each catalog stores immutable versions of its
  entries; a writer publishes a modified copy. Session-local writes hold one
  admission lock, fail after `Close()`, and release replaced versions after
  unlocking. Every SQL statement plans against one snapshot of the temporary and
  main schemas taken under that lock, so all of its table and view references
  read the same versions. Registered `Query` objects are temporary entries.
- **Host catalogs** (`Session::RegisterCatalog`): a session keeps `Catalog` objects by
  case-folded catalog name, in the snapshot that each statement takes. A name
  `catalog.schema.table` whose catalog is not the session's own goes to `ResolveTable`,
  which returns a `Query` of the session or nothing. The planner keeps the answer for
  the statement as a registered query with its own version, so all references read one
  `Query`. Every planner state of a statement shares the answers. Looking up a name that
  the thread is already looking up is an error, as a cyclic view is, unless a lookup has
  put another catalog with transactions in its place. `Catalog::BeginStatement` can return
  an object for the statement that answers instead, so that all tables come from one
  snapshot. `StatementReads` has these objects and their answers until the last planning
  ends, and with them the registered catalogs and the time of the statement. A
  statement that the host plans to find an answer uses those of the statement around it,
  which it finds through `ActiveStatement::Reads`. A version in `AT (...)` is part of
  the key of an answer, like the arguments of a table function. A list of tables
  (`ListTables`, ADBC `GetObjects`) plans views without host catalogs, so it never asks
  one.
- **Writes to a host's table** (`HostWrite`): `INSERT` into a name of a host catalog asks
  `CatalogTransaction::ResolveWriteTarget` once, however often the statement is planned. From
  that answer on, one `Commit` or `Rollback` follows; the destructor rolls back, so a
  statement that is only planned does too. The object keeps the transaction, while those
  of the other catalogs end with the planning. Such a statement never shares the
  transaction or the time of a statement around it, because it ends its own
  (`StatementState::ReadAlone`). The thread of the caller reads the query as a stream and
  gives each batch to the one writer. A stream says that it has ended only when all tasks
  of the query have, so an error behind a `LIMIT` still prevents the commit. While the
  thread is in the host, nobody looks at the query. So the cancel hook of the query, which
  also runs when it fails, cancels the token of the writer. An exception of the host ends
  the query through `QueryAccess::End`, which throws the query's own error if that came
  first. The query may be over when the host refuses its last batch, so the exception is
  kept apart and thrown after that. `CREATE TABLE` and `DROP TABLE` stage their change in the
  same object and share its one commit. `CREATE TABLE AS` is an `INSERT` into a table that is
  only staged. Its query is planned once. When the host has said what it has made of the
  columns, a projection on top of that plan casts the rows to its types. `UPDATE` and `DELETE`
  read `WriteTarget::rows`, plan their conditions and values as for a table of the session
  (`PlanChangedRows`), and select the columns of the host that say which row it is, without looking
  at them. The host cannot collect another query of the runtime while it takes rows
  (`RuntimeAccess::GiveRows`), since the first one keeps its memory until then. From `Commit` on,
  an error stays as it is, even if the statement was cancelled.
- **Active statements** (`ActiveStatement`): the runtime lists each statement from
  before it is parsed until it ends, so that a cancel finds it while it is planned and
  has no query yet. `Session::Cancel()`, both `Close()` and the shutdown at the end of a
  Python program decide in one step what they cancel: they mark the statements and the
  running queries under the lock of the list and that of the scheduler. They take both
  before the first mark, so that whoever sees a cancelled token and starts something
  waits until the decision is complete. After that, without a lock, they run the
  callbacks that host code gave to its `CancelToken`. What starts meanwhile is not
  affected, and a callback runs even if its statement has ended by then. The list has a
  lock of its own because the scheduler's is the busiest one. Every call to the host
  during planning goes through `ActiveStatement::AskHost`, which makes a cancelled
  statement fail whatever the host answers. A statement that only reads decides at its
  end whether it was cancelled, also if planning ends with an error. A query that has
  failed keeps its own error, even if a cancel follows. Any other error counts as a
  consequence of the cancel, such as a catalog that `Close()` has dropped. One that
  writes decides under the lock of the catalog, right before it publishes, so that a
  change in the catalog is never reported as cancelled. A script is in the list as a
  whole too, for a cancel between two of its statements. These are part of it, as is a
  statement that host code runs for its answer, also on another session: until they end,
  their tokens count as cancelled as soon as the outer one is, and a query that they run
  is cancelled with them. A closed session or runtime starts no statement.
- **Host functions** (`Session::RegisterFunction`): kept by case-folded name in the same
  snapshot. `host_calls.cc` takes each call out of the SELECT list, after aliases in the
  list are resolved and before GROUP BY and later clauses read it, and adds a plan step
  (`BoundPlan::call`) on top of FROM and WHERE. The item then reads the step's column, so
  the call is never folded, pushed down, copied or pruned as an expression. Every other
  place refuses calls, and so does a position that `IfElse`, `Coalesce` or `SimpleCase`
  can skip. A call that takes an aggregate gets its step after the grouping and HAVING, by the same
  rules. `CheckFunctionName` plans `name()` to find out whether a name is built in.
- **Host aggregates** (`Session::RegisterAggregate`): the parser marks calls of registered names, so
  every rule for aggregates in a statement holds for them. A `GROUP BY` with such a call is a plan step
  of its own (`src/host_aggregate.cc`), and no rewrite moves across it. The ordinary grouping has many
  special paths, and each of them would have to know about states that only the host can read. Quixote
  owns one state for each group. Threads group their rows apart from each other, then merge. With more
  groups than threads, each thread merges one part of them from all sources, and a state that only one
  thread has goes over as it is. With fewer groups, threads merge the states of a group two at a time.
  States stay in memory, so at the memory limit the query ends.
- **Host table functions** (`Session::RegisterTableFunction`): kept in the same
  snapshot, in a map of their own. `table_functions.cc` puts the arguments of a call in
  `FROM`, by position or by name, into the order of the declaration and evaluates them to
  literals of the declared types. Nothing stands for an argument that the call leaves
  out, which is not the same as NULL. `CallTableFunction` asks the host for a `Query`. It
  is kept in `StatementState::host_tables`, by the function's name and the exact
  values of the arguments (`Value::operator==`). So equal calls read one `Query`, also
  when the planner plans a part of the statement twice, and a call that is already
  running on the thread is an error. If a parameter has no value yet, the planner records
  the declared type and stops at the call as it does at `read_parquet(?)`: the host never
  sees an invented value.
- **Name resolution order** for an unqualified table `t`:
  1. Statement-local CTEs (innermost scope first).
  2. Per-call `tables` map passed to `Session::Sql` / `Session::Execute` (only
     for top-level statement references, not inside persistent view bodies).
  3. Session-local / temporary catalog (`temp.t` or unqualified `t`).
  4. Shared database catalog (`main.t` or `quixote.main.t`).
- **Identifier case policy (DuckDB-compatible)**:
  - ASCII case-insensitive lookup with preserved display casing for both
    unquoted and quoted identifiers.
  - Reject ambiguous imported column names (e.g., an Arrow table containing both
    `A` and `a`) at lookup time with an ambiguity error.
  - Duplicate top-level output column names receive deterministic `_1`, `_2`,
    ... suffixes, avoiding collisions with existing names (such as `x, x, x_1`
    producing `x, x_2, x_1`).

### 2.2 Public C++ API

Header split avoids circularity (`query.h` includes `runtime.h` and defines
`ExecutionOptions`):
- Declare `CatalogObjectKind`, `CatalogEntry`, `SqlCatalog`, and
  `SqlExecutionResult` in `include/quixote/sql.h` (which includes `query.h`).
- On `Session` (`include/quixote/runtime.h`, with `ExecutionOptions` forward-
  declared or declared before `Session`):
  - `void RegisterTable(std::string name, Table table);`
  - `void RegisterQuery(std::string name, Query query);`
  - `bool Unregister(std::string_view name);`
  - `void RegisterCatalog(std::string name, std::shared_ptr<Catalog> catalog);`
  - `void RegisterCatalog(std::string name, <function (BindContext, TableName) -> optional<Query>>);`
  - `bool UnregisterCatalog(std::string_view name);`
  - `void RegisterFunction(std::string name, ScalarFunction function);`
  - `bool UnregisterFunction(std::string_view name);`
  - `void RegisterAggregate(std::string name, AggregateFunction function);`, whose types are in `quixote/aggregate_function.h`
  - `bool UnregisterAggregate(std::string_view name);`
  - `void RegisterTableFunction(std::string name, TableFunction function);`, whose types are in `quixote/table_function.h`
  - `bool UnregisterTableFunction(std::string_view name);`
  - `std::vector<CatalogEntry> ListTables() const;`
  - `Schema GetTableSchema(std::string_view name) const;`
  - `Query Sql(std::string_view statement, const SqlCatalog& tables = {}) const;`
    - Pure `const`, single read-only query (`SELECT`, `WITH`, set ops, `VALUES`,
      `EXPLAIN`, `SHOW TABLES`, `DESCRIBE`), zero source pulls. Captures the
      catalog snapshot at bind time. Rejects DDL directing callers to `Execute`.
  - `SqlExecutionResult Execute(std::string_view script, const SqlCatalog& tables = {}, ExecutionOptions options = {});`
    - Executes single or semicolon-separated multi-statement scripts including
      `CREATE [OR REPLACE] [TEMP|TEMPORARY] VIEW [IF NOT EXISTS]`,
      `DROP VIEW [IF EXISTS]`,
      `CREATE [OR REPLACE] [TEMP|TEMPORARY] TABLE [IF NOT EXISTS] ... AS <query>`,
      `DROP TABLE [IF EXISTS]`,
      `COPY (<query>) TO '<path>' [(FORMAT PARQUET, ...)]`, and queries.
    - Non-transactional autocommit per statement: earlier completed statements
      persist if a later statement fails (documented explicitly). Returns the
      last statement's `SqlExecutionResult`.

Parquet helpers in `include/quixote/parquet.h`:
- `void EnableParquetSql(Session& session);`
- `void RegisterParquet(Session& session, std::string name, const std::string& path);`
- `void RegisterParquet(Session& session, std::string name, const std::vector<std::string>& paths);`

### 2.3 Public Python API and ownership

- Methods on `quixote.Session`:
  - `session.register(name, source)` (accepts `Query`, `Result`, `Batch`, Arrow
    PyCapsule array/stream producer, or Parquet path / directory / path list)
  - `session.unregister(name) -> bool`
  - `session.tables() -> list[str]`
  - `session.sql(statement, *, tables=None) -> Query`
  - `session.execute(statement, *, tables=None, memory_limit=None, max_contexts=None, profile=False) -> Result | None`
- Ownership:
  - A registered `Query` goes into the native session-local catalog through
    `Session::RegisterQuery`, so TEMP views and later statements resolve it.
    Persistent views reject it with a message that names `CREATE TEMP VIEW`.
  - `Result`, `Batch` and Arrow producers become immutable `Table` entries.
    Arrow streams are drained once at registration because a stream admits one read.
  - `Session::Close()` and `~Session()` clear session-local queries, which breaks
    the native `SessionState -> Query -> SessionState` cycle. A registered Arrow
    producer is released when its session closes.
  - A Python producer object that itself references the owning session is not
    visible to the Python GC through native storage; this matches the existing
    `from_arrow` ownership and is not addressed here.

## Part 3: SQL frontend (`src/sql/`)

### 3.1 Dialect and grammar boundaries

- Zero external dependencies. Handwritten C++20 lexer, recursive-descent + Pratt
  parser with strict nesting depth (`kMaxParseDepth = 128`), view/CTE expansion
  limit (`kMaxExpansionDepth = 32`), and expression-chain guard.
- Dialect rules (aligned with DuckDB / Quixote semantics):
  - `ORDER BY` defaults to `NULLS LAST` for both `ASC` and `DESC` (matching
    DuckDB 2.0.1 and Quixote `SortKey`). Explicit `NULLS FIRST` / `NULLS LAST`
    always honored.
  - `SELECT` without `FROM` evaluates over a synthetic 1-row empty-schema input.
  - `HAVING` without `GROUP BY` or aggregates creates an implicit global group
    (1 row on empty or non-empty input; rejects ungrouped column references).
  - `concat(a, b, ...)` ignores NULLs (converting NULL to `""` like DuckDB/Postgres);
    `a || b` propagates NULL (SQL standard).
  - `LIKE` / `ILIKE` require string literal patterns (runtime non-literal
    patterns reject with `NotImplemented`); `ILIKE` performs ASCII/Unicode
    case-folded matching via Quixote's UTF-8 `Lower()` + `Like()`.
  - `SUBSTRING(s FROM pos FOR len)` / `SUBSTR(s, pos, len)` require integer
    literal `pos`/`len` (matching Quixote `Expr::Substr`); optional `FOR len`
    omitted uses `INT64_MAX`.
  - `SUM` of signed integers returns `Int64` (matching Quixote's native
    `GroupBy` / `Select` reduction); `SUM` of unsigned integers returns `UInt64`;
    `SUM` of `Decimal128(p, s)` returns `Decimal128(38, s)`; `AVG` returns `Float64`.
  - `CAST('YYYY-MM-DD' AS DATE)` and `DATE 'YYYY-MM-DD'` convert date string
    literals at bind time (since core `Cast` does not parse UTF-8 dates);
    `TIMESTAMP '...'` converts ISO-8601 literals; `INTERVAL 'N' UNIT` folds
    exact calendar arithmetic on date/timestamp literals and lowers day offsets
    to `DateAddDays`.
  - Window functions support `PARTITION BY` and `ORDER BY` with Quixote's
    default peer-group frame; explicit custom frame bounds reject with
    `NotImplemented`.
  - `WITH RECURSIVE` plans the part after the last `UNION` once, with the name of
    the expression bound to the working table (`PlanRecursiveCte`). If the plan of
    that part reads the working table, `QueryAccess::Iterate` runs it in rounds. If
    not, the two parts combine like any other set operation. Everywhere else the
    name resolves as if the expression did not exist, as in DuckDB, so no syntax
    check decides whether a query is recursive. If a column of the first part is a
    bare `NULL`, that part is planned for guessed types until it returns the types
    that it was given (`TypesOfNulls`).

### 3.2 Join ordering and outer-join pushdown boundaries

- Parse explicit `JOIN` tighter than comma joins and honor parenthesized join
  subtrees.
- Reorder ONLY contiguous inner-join / comma-join regions using greedy connected
  table selection over extracted equi-join predicates (including common equality
  conjuncts extracted across all arms of a top-level `OR`, as in TPC-H Q19).
  `SettleOnNames` looks up the names of each `ON` as soon as the two sides of its
  join are collected, because the region also holds tables that are joined later. A
  subquery in `ON` is planned after the region is joined, so it keeps the columns of
  its own join (`OnScope`). The tables before the join would need a second scope, so
  it cannot name them.
- Outer-join pushdown boundaries:
  - A `WHERE` conjunct goes below an outer join when it reads one side only and the
    join adds no null rows for that side: the left side of `LEFT`, the right side
    of `RIGHT`. A column that `USING` merged counts as a column of that side, if
    both have one type that is not floating point. A semi or anti join only takes
    conditions on the side that it returns.
  - A conjunct that cannot be true where one side is all null removes the rows that
    the join adds there. `FULL` then becomes `LEFT` or `RIGHT`, and those become an
    inner join, whose tables join the inner region around it. `OutcomesWithNulls`
    decides this from a list of operators that are null for a null operand.
    Anything else, such as `coalesce` or `CASE`, counts as possibly true.
  - A `LEFT` or `RIGHT JOIN` becomes an anti join if `WHERE` leaves only the rows without
    a match, as in `A LEFT JOIN B ON A.k = B.k WHERE B.k IS NULL`. The columns of the
    other side are then typed `NULL`s above it. In a row with a match, a column is not
    `NULL` if its input has no `NULL` there, or if `ON` is not true for one. The join
    stays as it is if that could hide an error: of `ON`, of the other side, or of the
    condition that decides and those before it. This does not apply to `FULL` and `ASOF`.
  - A conjunct that can fail only goes below the join when it would have seen each
    row of that side above it: the join keeps them all, and no earlier conjunct
    stays above. In the same way, the `ON` of a join that `WHERE` changed to another
    kind only gives up conditions that cannot fail. Conjuncts with a subquery stay
    above.
  - A relation remembers what its joins were planned from (`JoinInputs`), because
    the names in `WHERE` are only known once both sides are planned. With new
    conditions `PlanJoin` runs again on those inputs. `PlaceConditions` decides
    where the conditions go before anything is planned again, so each join is
    planned a fixed number of times.
  - `A LEFT JOIN B ON eq AND P(B)`: RHS-only conjuncts `P(B)` may push to `B`
    before the join (exact semantics; accelerates Q13). All other `ON` terms
    stay in join `residual_filter`.
  - `A RIGHT JOIN B ON eq AND P(A)`: symmetric LHS-only pushdown to `A`.
  - `A FULL OUTER JOIN B ON ...`: no `ON` conjunct pushes past the join.
  - `USING (k1, ...)`: coalesces keys on `FULL JOIN` (`COALESCE(lhs.k, rhs.k)`),
    places `USING` keys first in `*` expansion.
  - `NATURAL` is `USING` on the visible names both inputs have, in the order of the
    left input. The planner finds them once it has planned both inputs.
- A join with no equality between its inputs is a nested loop: the hash join with no
  keys, whose filter tests each probe row against every retained build row. Each
  step tests a bounded number of pairs, so the join streams its output and responds
  to cancellation, and a range of probe rows covers about a million pairs, so a few
  probe rows still use every worker. The build input stays in memory and fails the
  query over its budget. It does not spill.
- `a IS NOT DISTINCT FROM b` between two columns becomes two keys (`KeysWithNulls`):
  the column with a value in the place of `NULL`, and whether it is `NULL`. If one of
  the columns is never `NULL`, it is `a = b`. This is only done where no `=` connects
  the two inputs, also through other tables, or a subquery with the query around it.
  Beside a selective `=`, testing the condition on the few pairs that it finds was up
  to five times faster than looking up two more keys.
- If the filter of such a join only compares numbers, dates and times, and cannot
  fail, nothing is copied before the filter has kept a pair (`src/pair_filter.h`).
  One row of a side at a time becomes constants in a copy of the filter, which then
  reads a run of rows of the other side. That side is the longer one of the build
  input and the block of probe rows at hand.

### 3.3 Exact subquery decorrelation (`src/sql/decorrelate.cc`)

Scoping: before any rewrite, each correlated subquery binds its outer references
once. A name with any match in the inner scope (even an ambiguous one) is inner;
otherwise it must resolve unambiguously in the outer scope, and it is bound to
the outer physical column (an outer `struct.field` becomes `struct_field` on it).
Later steps bind outer references by physical name only.

The forms 1 to 9 apply to a top-level `WHERE` / `HAVING` conjunct. Anywhere else
(under `OR`, `NOT` or `CASE`, or in a `SELECT` item), `EXISTS`, `IN` and
`ANY` / `ALL` add a Boolean column to the outer rows, and a scalar subquery adds
its value.

The subquery runs before the expression around it, and so does the check for a
second row. It therefore also fails for a row whose `CASE` branch or `OR` side
does not need the value, as DuckDB does. An attempt to check only the rows that
need it was dropped: it had to repeat the conditions of the expression outside
it, where window functions, `QUALIFY` and the common type of a `CASE` are not
known yet. Conjuncts without a subquery run first (`ApplyConjuncts`), so a
correlated subquery is not checked for the rows they remove.

1. **Uncorrelated `EXISTS` / `NOT EXISTS`**: inner `LIMIT 1` -> `count(*)` ->
   `Cross` join -> `count > 0` (or `count == 0`).
2. **Uncorrelated `x IN (SELECT y ...)`**: coerce `x` and `y` -> `LeftSemi` join
   on `(x = y)`.
3. **Uncorrelated `x NOT IN (SELECT y ...)`** (exact 3VL, including empty RHS):
   - Always compute 1-row scalar summary `non_empty = (count(*) > 0)` and
     `has_null = (count(*) > count(y))` (for non-nullable `y`, `has_null` is
     `false` statically, while `non_empty` is STILL computed!).
   - `Cross` join summary -> filter `NOT has_null AND (NOT non_empty OR x IS NOT NULL)`
     -> `LeftAnti` join on `(x = y)`.
4. **Correlated `x IN (SELECT y ... WHERE corr_eqs)`**: `LeftSemi` join on
   `(corr_outer..., x) = (corr_inner..., y)` with any non-equi correlation
   residual.
5. **Correlated `x NOT IN (SELECT y ... WHERE corr_eqs)`** (exact 3VL):
   - Group inner by `corr_inner` computing `non_empty = true` and
     `has_null = (count(*) > count(y))`.
   - `Left` join outer with grouped flags on `corr_outer = corr_inner` ->
     filter `NOT COALESCE(has_null, false) AND (NOT COALESCE(non_empty, false) OR x IS NOT NULL)`
     -> `LeftAnti` join on `(corr_outer..., x) = (corr_inner..., y)`.
6. **Correlated `EXISTS` / `NOT EXISTS`**: split inner `WHERE` into inner-only
   filters (pushed to RHS), equi-correlation keys, and non-equi correlation
   residuals -> `LeftSemi` / `LeftAnti` join.
7. **Uncorrelated scalar `(SELECT ...)`**:
   - Require exactly 1 output column.
   - Only skip `SingleRow` when the subquery is a pure ungrouped aggregate with
     NO `GROUP BY`, NO `HAVING`, and NO `LIMIT`/`OFFSET`.
   - Otherwise wrap with `SingleRow` stage (0 rows -> NULL; >1 rows -> error),
     then `Cross` join.
8. **Correlated scalar aggregate `(SELECT f(agg...) ... WHERE corr_eqs [HAVING ...])`**:
   - Require exactly 1 output column.
   - Filter inner by inner-only predicates, group by distinct correlation key
     pairs (`i.k = o.a AND i.k = o.b` adds residual `o.a = o.b` or projects
     separate keys), compute ONLY raw aggregates on RHS.
   - `Left` join outer with grouped RHS on correlation keys.
   - Restore empty-group defaults (`COALESCE(cnt, 0)` for `COUNT`/`COUNT(*)`,
     `NULL` for `MIN`/`MAX`/`SUM`/`AVG`), apply inner `HAVING` (on unmatched
     group, `HAVING` fails -> output becomes NULL), and THEN evaluate wrapper
     expression `f(...)` on the joined result (so `COUNT(*) + 1` -> `1` and
     `COALESCE(SUM(x), 7)` -> `7` on absent groups!).
   - Optimization: convert `Left` to `Inner` ONLY when the entire enclosing
     top-level `WHERE` predicate is proven strictly null-rejecting on the
     absent-group value (no `COALESCE`/`IS NULL`/`CASE` recovery, no `COUNT`,
     no `HAVING`, as in Q02, Q17, Q20).
   - Optimization: when the outer relation is estimated to have fewer rows than
     the grouped RHS has groups, `LeftSemi` join the inner rows to the outer
     relation's distinct correlation keys before grouping. A group no outer
     row asks for is never read, so the result is unchanged; an error in the
     aggregate argument of such a row is no longer raised. The rewrite reads
     the outer relation twice. The engine evaluates a relation that one query
     reads twice only once whenever a second read could give other rows (a
     stream source, `LIMIT`, window function, `any_value` or floating-point
     aggregate), so both reads agree.
9. **Correlated non-aggregate scalar `(SELECT expr ... WHERE corr_eqs)`**:
   - Require exactly 1 output column.
   - Restrict inner to **demanded** outer correlation keys first via `LeftSemi`
     join with outer keys (so unrequested inner keys with >1 rows never trigger
     spurious errors!).
   - Group restricted inner by correlation keys computing `cnt = count(*)` and
     `val = any_value(expr)`, assert `cnt <= 1` via `Op::Assert`, then `Left`
     join with outer on correlation keys.

10. **Any other comparison, and `LATERAL`** (`src/sql/unnest.cc`). `JoinsByEquality`
    decides whether forms 4 to 9 can answer a subquery: it has an equality between
    an inner and an outer expression, no `GROUP BY`, `LIMIT` or common table
    expression, and no aggregate that reads an outer column. Otherwise:
    - The *domain* is the distinct combinations of the outer columns that the
      subquery reads. A row number stands in for them when one cannot be a key: a
      list, a struct, or a nullable type without a value to stand for NULL, such as
      `BLOB`.
    - The domain joins the subquery's `FROM` as one more table. `PlanSelectQuery`
      adds the domain's keys (`DomainRows`) to `GROUP BY` and `DISTINCT`. `LIMIT`
      and `OFFSET` become a filter on `row_number()` for each domain row.
      `LIMIT 1` becomes a grouping with `first()` if the planner expects at least 100
      rows for each domain row. That keeps one row for each of them and not all pairs.
    - An aggregate without `GROUP BY` is grouped by the domain, then joined to the
      domain again, so a combination without input still has its row and `COUNT` is
      0 there. `HAVING` and the `SELECT` list come after that join.
    - The result joins back on the domain's keys. A nullable key becomes two, its
      value with a placeholder for NULL and whether it is NULL, because NULL must
      equal NULL here. The subquery is then of form 4, 6 or 9 with those keys, or
      a plain left join when it has at most one row.

    Two rules keep outer names apart from the subquery's own:
    - `FindOuterReads` settles each name once, against the subquery's planned
      tables. As in DuckDB, a name is the subquery's own column, then an alias of
      its `SELECT` list, then an outer column. An aggregate in `HAVING` looks for
      the outer column before the alias.
    - After that an outer column has only a physical name. Outside `WHERE` it is an
      `ExprKind::Outer`, a constant and not a column, so `GROUP BY ALL`, stars,
      `USING` and the check for ungrouped columns do not see it.

    A subquery can also read a query more than one step further out. Looking for that
    takes time in every nested query, and few do it, so the planner first plans
    without. Such a read then fails, and notes in `PlannerState::reads` where the
    subquery begins that has to pass the column on. `PlanSelectQuery` plans the
    `SELECT` around that subquery again. `SettleReadsFurtherIn` now gives the column
    its physical name in there, and it becomes one of the columns that the subquery
    reads, so its domain has it. Each place is noted once, so the work grows with the
    number of subqueries and does not double with each level. Aggregates and computed
    group keys that a subquery reads are found in the same way.

    DuckDB also puts the outer column first in `QUALIFY`, in the windows it uses,
    and in the text of an alias that `HAVING` or `QUALIFY` names. The last one gives
    a condition on another value than the output of that name. `RefuseHiddenAliases`
    refuses such a name in every `SELECT` inside a subquery, because the alias would
    be a silent difference. The outer name can also be an alias of the outer `SELECT`
    or a column that its `GROUP BY` removed, so a scope keeps that `SELECT`
    (`PlannedSelect`). A derived table without `LATERAL` has no scope for the tables
    beside it, although DuckDB reads those: two joined subqueries that each keep
    `rn = 1` must filter on their own `rn`.

    A read from any other part of the subquery fails to bind. `RefuseOuterRead`
    then finds the name in a query further out and says which part is at fault.

    For `LATERAL` the outer rows are the tables to the left. In
    `t, LATERAL (...) l LEFT JOIN x`, the comma binds last: `l` is planned for `t`,
    joins `x`, and the result joins `t`. A condition that only reads the left tables
    applies before the subquery is planned for them. One that only reads plain
    columns of the subquery moves into its `WHERE` (`src/sql/lateral_conditions.cc`),
    unless it can fail, or the subquery has a `LIMIT`, a window or a total. A column
    can also be a constant, or one of the left tables that the subquery passes on. It
    cannot be a calculation, which the subquery would do also for rows that its
    comparison with the left tables drops. The names of both sides are known only
    afterwards, so `PlanLateralJoin` then checks both, and plans again without them
    if a name meant something else. A condition that
    compares the subquery with the left tables stays above the join. In the subquery
    it would add a column to the domain, which can then have far more rows.

    A subquery that reads nothing of the left tables needs no domain. It joins them
    as a derived table does, and `OrderWithOthers` in `src/sql/planner.cc` lets the
    tables behind it join in the same order. It does not if a condition of these
    joins can fail, which could then see a row that it does not see in the written
    order, or for more than eight tables.

    `PlannerState::subquery_facts` keeps that answer, and the column names of the
    `FROM` of every subquery, for the rest of the statement. The names decide how a
    subquery is planned, and finding them means planning its `FROM`. Doing that each
    time would double the work with each level of nesting. The facts go by syntax
    tree, so a view is parsed once for each statement.

    The rewrite reads the outer rows twice. Several subqueries in one expression
    list all take their domains from the rows as they were before the first of them
    (`Relation::added`), and the outer rows are marked as read whole
    (`QueryData::read_whole`), so the engine evaluates them once even where a
    `LIMIT` stops it from sharing other inputs. The work grows by the same amount
    with each subquery. `explain()` prints a shared input once for each reader, so
    its text can grow much faster in a chain of them.

    Every step is an ordinary join, grouping, window or sort, so the memory limit,
    spilling and cancellation of those operators apply. With no equality between
    the domain and the subquery's tables, their join is a nested loop.

### 3.4 TPC-H Q01–Q22 verification contract

- Verify all 22 unmodified DuckDB 2.0.1 TPC-H SQL queries against direct DuckDB
  Arrow output on the same Parquet dataset (SF 0.01 generated once per test
  session, with explicit local/cached fixture provisioning so wheel tests never
  unexpectedly skip and fail if any query ID is missing).
- Require exact column names, Arrow types (accounting explicitly and strictly
  for the documented `SUM(int)` `Int64` vs DuckDB `Decimal128(38, 0)` difference
  in Q12 only — no silent float coercion or aggregate renaming!), decimal scales,
  multiplicity, and sort order (allowing permutations only within ties, and
  float tolerance only for float columns).
- Include a dedicated positive Q17 fixture (since SF 0.01 Q17 returns `NULL`)
  verifying non-NULL exact output, plus a Q19 plan test asserting a keyed join
  and a Q15 reuse test asserting shared CTE execution.

## Part 4: ADBC 1.1 C API and Python integration

### 4.1 Vendored specification header and CMake targets

- Vendor canonical Apache Arrow ADBC 1.1.0 `adbc.h` (pinned release + SHA-256
  in `third_party/provenance.json` + Apache-2.0 notice) into
  `third_party/adbc/include/arrow-adbc/adbc.h` and install it under
  `${CMAKE_INSTALL_INCLUDEDIR}/arrow-adbc/adbc.h`.
- Public header `include/quixote/adbc.h` includes `<arrow-adbc/adbc.h>` and
  declares `extern "C" QUIXOTE_EXPORT AdbcStatusCode QuixoteAdbcDriverInit(int, void*, struct AdbcError*)`.
- Targets:
  - `Quixote::adbc` (PIC static archive, installed as CMake component `adbc`;
    `QuixoteConfig.cmake` pulls optional `parquet` dependency in link order and
    preserves macOS private Zstd force-loading).
  - `quixote_adbc_shared` (`libquixote_adbc.{so,dylib}`): exports ONLY
    `AdbcDriverInit` and `QuixoteAdbcDriverInit` (all internal dispatch
    functions stay hidden so loading beside a driver manager or a second ADBC
    driver cannot interpose `Adbc*` symbols!). Installed under the `Development`
    CMake component. The Python module `_native` is the driver as well: it
    exports the same two entry points, and a program without Python can load it,
    so the package holds the engine once. For that its references to Python are
    weak on Linux and macOS. Windows has no weak references, so there they are
    pointers of our own, which the module fills when it is loaded into a process
    that has Python (`python/bindings/python_names.cc`).

### 4.2 ABI version negotiation, error handling, and cancellation

- `AdbcDriverInit` / `QuixoteAdbcDriverInit`:
  - `ADBC_VERSION_1_0_0`: writes ONLY `ADBC_DRIVER_1_0_0_SIZE` bytes.
  - `ADBC_VERSION_1_1_0`: writes `ADBC_DRIVER_1_1_0_SIZE` bytes.
  - Other versions: return `ADBC_STATUS_NOT_IMPLEMENTED`.
- `AdbcError` handling:
  - Accept `error == nullptr` on every call.
  - Check `error->vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA`
    independently of driver version before accessing `private_data` /
    `private_driver`, including on release and allocation failure.
  - Non-allocating static fallback error message on OOM.
  - Capture exact `AdbcStatusCode` before `ExportStream` collapses native errors
    to `errno` (`EIO`).
  - `ErrorFromArrayStream`: verifies stream ownership (via our `release`
    function pointer), handles `status == nullptr`, returns stream-owned
    borrowed `const AdbcError*` for our streams, and returns `nullptr` leaving
    `*status` untouched for foreign streams.
- Execution lifecycle and cancellation (strictly matching ADBC 1.1 spec):
  - `AdbcDatabase` owns `Runtime` + thread-safe `DatabaseCatalog` + live
    connection counter. `DatabaseRelease` fails with `ADBC_STATUS_INVALID_STATE`
    if live connections remain.
  - `AdbcConnection` owns `Session` + temp catalog. `ConnectionRelease` cancels
    and closes `Session`, also if live statements remain, and never refuses:
    the driver manager forgets the driver after that call, whatever it returns,
    and a second release would free our object as one of its own. The statements
    share the connection's state until the last one is released, and calls that
    need the session fail with "closed".
  - `AdbcStatement` owns a per-execution token (`execution_id` + cancel hook
    published before execution starts so queued admission is cancellable too!).
    Per ADBC spec:
    - Calling `StatementExecuteQuery`, `StatementPrepare`, `StatementExecuteSchema`,
      or `StatementRelease` cancels and invalidates any active unconsumed stream
      from a prior execution on that statement, without affecting previously
      delivered `ArrowArray` batches (which stay independently releasable).
    - Releasing a stale `ArrowArrayStream` never cancels a newer replacement
      execution on the same statement.
    - `StatementCancel` cancels only this statement's active execution and returns
      `ADBC_STATUS_INVALID_STATE` when there is nothing to cancel (as does
      `ConnectionCancel`), per `adbc.h`. Queries, including the profiled query
      of `EXPLAIN ANALYZE`, run as statement-owned streams; synchronous DDL is
      cancelled through the connection's session.
    - `ConnectionCancel` calls `Session::Cancel()` and advances a connection
      cancel epoch that binding and ingest check before publishing.
    - A stream released before its end, or a synchronous run that fails, leaves
      nothing for either cancel call.
    - A statement without result rows returns a `Count` batch built directly,
      so nothing can fail after its DDL has taken effect.

### 4.3 Bulk ingest and metadata

- **Bulk ingest (`adbc.ingest.*`)**:
  - Supports `target_table`, `target_catalog`, `target_db_schema`, `temporary`
    (rejecting `temporary="true"` combined with explicit catalog/schema per
    ADBC spec), and modes `create` (default), `append`, `replace`,
    `create_append`.
  - `BindStream` buffers the caller's batches, failing once their buffers
    exceed the connection's query memory limit. Ingest imports them OUTSIDE the
    catalog mutex into a `Table` kept on the binding (so a failed ingest can
    run again), checks cancellation, then
    atomically validates and publishes under the catalog lock (leaving prior
    table untouched on failure/cancel, returning `NOT_FOUND` on missing `append`
    target, `ALREADY_EXISTS` on duplicate `create` or schema mismatch on
    `append`/`create_append`).
- **Metadata (`src/adbc/metadata.cc`)**:
  - Built directly with nanoarrow 0.9.0 C builders (exact ADBC 1.1 schemas even
    on zero rows).
  - `GetInfo`: `info_codes == nullptr` returns all supported codes;
    `info_codes != nullptr && info_codes_length == 0` returns 0 rows; unknown
    codes omitted.
  - `GetObjects`: complete recursive schema including `table_constraints` and
    `constraint_column_usage`, 1-based `ordinal_position`, `NULL` list for
    depth-truncated children vs empty list for empty children, `NULL` filter =
    no filter vs `""` filter = match empty string.
  - `GetParameterSchema`: empty names for anonymous `?` placeholders, Arrow
    `NullType` (`"n"`) for untyped placeholders.

### 4.4 Python ADBC integration and wheel qualification

- Keep `pyproject.toml` `dependencies = []`; add `adbc-driver-manager` to the
  `interop` dependency group (and lock in `uv.lock`).
- `python/quixote/adbc.py`:
  - `driver_path() -> pathlib.Path` returning the compiled `_native` extension.
  - `connect(*, db_kwargs=None, conn_kwargs=None)` wrapping
    `adbc_driver_manager.dbapi.connect(..., autocommit=True)`; autocommit is the
    only mode. Low-level access uses `adbc_driver_manager.AdbcDatabase` with
    `driver_path()` directly.
- Qualification updates (`tests/wheel/run.py`, `scripts/wheel_manifest.py`,
  `tests/consumer/CMakeLists.txt`):
  - Bare wheel check audits the driver's exported symbols and loaded
    libraries (no `libarrow`, `libparquet`, `libzstd`, `libthrift`, `libpython`)
    and verifies a standalone C11 process can `dlopen` the repaired wheel's
    driver directly.
  - Relocated C++ SDK consumers verify core-only SQL, Parquet SQL, static ADBC
    with Parquet off/on, and dynamic ADBC loading.

## Part 5: Sequential implementation milestones

1. **1A (Core prerequisites)**: `LitNull`/`Op::TypedNull`, enable `Decimal128`
   in `BindGroupBy`, `Op::Between`/`Op::InExprs`, `SingleRow`/`Op::Assert`,
   with focused native & Python tests.
2. **1B (Catalog & GC ownership)**: session-independent `DatabaseCatalog`,
   session-local catalog with clean teardown, `EnableParquetSql`, Python
   `_ArrowProducer`/`Sources` + `session.register`/`unregister`/`tables` + GC
   cycle/multi-connection tests.
3. **1C (SQL frontend & TPC-H Q01–Q22)**: lexer, parser, types, decorrelator,
   planner, DDL/EXPLAIN/VALUES/set ops/windows, C++/Python APIs, docs/examples,
   all 22 TPC-H queries against direct DuckDB Arrow output + positive Q17 +
   decorrelation edge cases + ASan/UBSan -> **Astra xhigh Milestone 1 review** ->
   push & open draft PR.
4. **2A (ADBC 1.1 C driver)**: vendor `adbc.h` 1.1.0, `Quixote::adbc` +
   `libquixote_adbc`, C11 1.0/1.1 ABI tests, `dlopen` tests, metadata/ingest/
   cancel/lifetime tests, relocated SDK consumers.
5. **2B (Python ADBC & wheel qualification)**: `quixote.adbc`, `uv.lock`,
   `test_adbc.py` via `adbc_driver_manager`, wheel/manifest audits, docs/examples,
   local wheel build & verification + ASan/UBSan -> **Astra xhigh Milestone 2
   review** -> push & update draft PR.
