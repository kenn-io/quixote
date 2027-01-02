// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <chrono>
#include <concepts>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <type_traits>
#include <variant>
#include <vector>
#include "quixote/batch.h"
#include "quixote/cancel_token.h"
#include "quixote/expression.h"
#include "quixote/runtime.h"
#include "quixote/value.h"

namespace quixote {
namespace detail { struct Input; struct CallPlan; struct PollLease; }
class QUIXOTE_EXPORT BatchSource {
 public:
  BatchSource() = default;
  virtual ~BatchSource() = default;
  virtual const Schema& schema() const = 0;
  virtual std::optional<Batch> Next() = 0;
  virtual void RequestCancel() noexcept = 0;
 private:
  friend struct detail::Input;
  std::atomic<bool> used_{false};
};

// EXPERIMENTAL: this class, PollBatchSource, BatchPending, BatchEnd, BatchPoll and
// Session::FromSource(std::shared_ptr<PollBatchSource>) can still change.
// Move-only, one-shot wake token passed to PollBatchSource::PollNext().
// Thread-safe: Wake() may be called from any thread, before or after PollNext() returns.
// After Wake(), the token is empty (`!wake`) and another Wake() does nothing.
// Dropping `wake` without calling Wake() is allowed if PollNext() returned a Batch or
// BatchEnd{}, or after RequestCancel(). Dropping a live SourceWake without calling Wake()
// after PollNext() returned BatchPending{} (when not cancelled) fails the query
// asynchronously on an engine worker thread, never on the caller's thread.
class QUIXOTE_EXPORT SourceWake {
 public:
  SourceWake() = default;
  SourceWake(SourceWake&& other) noexcept;
  SourceWake& operator=(SourceWake&& other) noexcept;
  SourceWake(const SourceWake&) = delete;
  SourceWake& operator=(const SourceWake&) = delete;
  ~SourceWake();

  void Wake() noexcept;
  explicit operator bool() const noexcept;

 private:
  friend struct detail::PollLease;
  explicit SourceWake(std::shared_ptr<detail::PollLease> lease) noexcept;
  std::shared_ptr<detail::PollLease> lease_;
};

struct BatchPending {};
struct BatchEnd {};
using BatchPoll = std::variant<BatchPending, Batch, BatchEnd>;

// EXPERIMENTAL: this class and Session::FromSource(std::shared_ptr<PollBatchSource>) can
// still change. Non-blocking, wake-driven batch source mirroring BatchSource.
// Each instance can be used by one execution only; a second execution fails with
// ErrorCode::Invalid. Unlike BatchSource (whose Next() runs on a dedicated waiting thread
// and may block), PollNext() runs on an engine worker thread without holding any engine
// lock and must not block. When no batch is ready yet, retain `wake` and return
// BatchPending{}; the query parks without holding a thread until `wake.Wake()` is called.
//
// Memory: while waiting on BatchPending{}, the query keeps its memory reservation. By
// default a query reserves nearly a quarter of the runtime's memory, so four idle
// waiting queries block every other query that needs more than a small part of it. Set
// ExecutionOptions::memory_limit low (or use a small session limit) when many poll
// queries may wait at the same time.
class QUIXOTE_EXPORT PollBatchSource {
 public:
  PollBatchSource() = default;
  virtual ~PollBatchSource() = default;
  virtual const Schema& schema() const = 0;
  virtual BatchPoll PollNext(SourceWake wake) = 0;
  virtual void RequestCancel() noexcept = 0;
 private:
  friend struct detail::Input;
  std::atomic<bool> used_{false};
};
// EXPERIMENTAL: this class and Session::RegisterFunction can still change.
// Computes a function that the host registered with Session::RegisterFunction, for one
// execution of a query. Quixote makes one call at a time, not always on the same thread.
class QUIXOTE_EXPORT FunctionEvaluator {
 public:
  FunctionEvaluator() = default;
  virtual ~FunctionEvaluator() = default;
  // `arguments` has one column for each argument, any of which can hold nulls, and between
  // 1 and 32768 rows. Return one column of the registered result type with the same number
  // of rows in the same order. Its name does not matter. Release what you exported from
  // `arguments` before returning, and keep no pointer into it: the memory can hold the data of
  // another query right after. An exception ends the query and reaches its caller unchanged.
  // This may wait, but see the guide for what it must not wait for.
  virtual Batch Evaluate(const Batch& arguments) = 0;
  // The query needs no more rows or was cancelled. Called at most once, on any thread, also
  // while Evaluate runs or just before it. Must not wait. Make Evaluate return soon, with any
  // batch or by throwing an EngineError of ErrorCode::Cancelled. Another exception fails the
  // query even if it has all the rows it needs. The query ends after Evaluate returns.
  virtual void RequestCancel() noexcept = 0;
 private:
  friend struct detail::CallPlan;
  std::atomic<bool> used_{false};
};
// EXPERIMENTAL: this and ScalarFunction can still change. What one execution of a call gets.
struct CallRequest {
  // Is cancelled as soon as the query needs no more rows or was cancelled, also while
  // ScalarFunction::open runs. FunctionEvaluator::RequestCancel tells the same, but only once
  // there is an evaluator, so watching one of the two is enough.
  CancelToken cancel = {};
};
// EXPERIMENTAL: this can still change. Optional documentation a host attaches
// to a registered function for Session::ListFunctions() and quixote_functions().
struct FunctionMetadata {
  std::optional<std::string> description{};
  std::vector<std::string> examples{};
};
// What Session::RegisterFunction registers.
struct ScalarFunction {
  std::vector<Type> arguments;
  Type result;
  // Returns a new evaluator each time. May wait, for example to connect.
  std::function<std::shared_ptr<FunctionEvaluator>(const CallRequest& request)> open;
  FunctionMetadata metadata{};
};
// What one execution needs from a table registered with
// Session::FromSource(schema, open).
struct ScanRequest {
  // Positions in the registered schema, without repeats. The source's schema and
  // its batches must hold exactly these columns in this order. Empty when only
  // the number of rows matters.
  std::vector<std::size_t> columns;

  // EXPERIMENTAL: these two structs can still change.
  struct Bound {
    Value value;
    bool inclusive = true;         // Whether `value` itself can pass.
  };
  // What a row needs in one column to pass the query's filter, and with
  // SourceOptions::allow_join_bounds, to find a match in its joins. Each member is a condition
  // of its own. A source may leave out the rows that break one, and no others. It may also
  // use only some members or none: the query checks every row again. A later release can
  // give conditions for more types, so ignore a filter on a column whose type you do not
  // handle. Values have the type of the column and are not NULL. Compare them as they are:
  // texts byte by byte, zeros included, and dates and unzoned timestamps by as_int64() in
  // the unit of the column, since the bound of a Date64 or timestamp can lie within a day or
  // second. For Float32 and Float64, read bounds with as_double(); `inclusive` describes the
  // emitted endpoint (adjusted to a representable value of the column's type and never NaN
  // or -0.0), -0.0 equals 0.0, and NaN is greater than every number (including +inf), so a
  // row with NaN passes min (for example `x > 5`) and fails max. If conditions of the query
  // contradict each other, some of them are left out.
  struct Filter {
    enum class Nulls : uint8_t { Any, None, Only };
    std::size_t column;            // Position in the registered schema, not in `columns`, which has it too.
    Nulls nulls = Nulls::Any;      // None if a null cannot pass, so also beside each condition below. Only stands alone.
    std::optional<Bound> min, max; // For integers (except UInt64), dates, unzoned timestamps, Float32, and Float64. min <= max.
    // For text. No value comes twice, and at most one of the two lists has values.
    std::vector<Value> one_of;     // The value is one of these. Empty if there is no such condition.
    std::vector<Value> none_of;    // The value is none of these. There can be more that cannot pass.
  };
  std::vector<Filter> filters;     // At most one for each column. A row must pass all of them.

  // EXPERIMENTAL: this can still change. Is cancelled as soon as the query needs no more rows or
  // was cancelled, also while `open` runs. BatchSource::RequestCancel tells the same, but only once
  // there is a source, so watching one of the two is enough.
  CancelToken cancel = {};

  // The schema that the source must have: `columns` of the registered schema, with its metadata.
  QUIXOTE_EXPORT Schema Project(const Schema& registered) const;
};
struct ExecutionOptions {
  std::optional<uint64_t> memory_limit;
  std::optional<std::size_t> max_contexts;
  bool profile = false;
  // Optional caller-supplied label reported in ExecutionInfo::tag while the query runs.
  std::string tag{};
  // EXPERIMENTAL: this field can still change.
  // Cancels only this execution when its CancelSource cancels, leaving the rest of the session running.
  CancelToken cancel = {};
};
enum class JoinType : uint8_t { Inner, Left, LeftSemi, LeftAnti, Cross, Right, Full, RightSemi, RightAnti };
// One end of a window frame, counted from the current row: a negative offset lies
// before it and a positive one after it. Without an offset the frame reaches the
// end of the partition on that side.
struct FrameBound {
  FrameBound() = default;
  FrameBound(std::nullopt_t) {}
  template <std::integral T>
  FrameBound(T rows)
      : offset(std::is_unsigned_v<T> ? LitUInt64(static_cast<uint64_t>(rows)) : Lit(static_cast<int64_t>(rows))) {}
  // A distance in the order key: an integer or decimal literal, or a floating-point one for a floating-point key.
  FrameBound(Expr literal) : offset(std::move(literal)) {}
  // A distance between dates, timestamps or times, such as {-1, "month"}.
  FrameBound(int64_t count, std::string interval) : offset(Lit(count)), unit(std::move(interval)) {}
  std::optional<Expr> offset;
  std::string unit;
};
// The rows of its partition that an aggregate or value function reads for each row.
// Rows counts rows, Groups counts groups of rows with equal order keys, and Range
// measures distance in the only order key. The default frame ends at the last peer
// of the current row.
struct WindowFrame {
  enum class Unit : uint8_t { Range, Rows, Groups };
  // Following leaves out all rows after the current one, also those with an equal order key, and Preceding
  // the current row and all before it.
  enum class Exclude : uint8_t { None, CurrentRow, Group, Ties, Following, Preceding };
  Unit unit = Unit::Range;
  FrameBound start, end = 0;
  Exclude exclude = Exclude::None;
};
// How Query::AsofJoin picks one row of the other query for each row.
struct AsofOptions {
  // Take the first row at or after the time instead of the last one at or before it.
  bool forward = false;
  // Leave out rows with exactly the same time.
  bool strict = false;
  // The greatest distance between the two times: an integer, or a pair such as {5, "second"} for dates,
  // timestamps and times. Months have no fixed length and are rejected.
  FrameBound within;
  std::string right_suffix = "_right";
};
// The times around that of a row whose rows Query::WindowJoin aggregates. An offset is a distance from the
// row's own time, negative before it: an integer, or a pair such as {-5, "minute"}. Without an offset the
// range has no end on that side. Months have no fixed length and are rejected.
// An offset can also be a time of the left row, such as Col("opened"): any expression with one of its columns, of the type of the time
// on the right. A row whose start or end is null has no range, and neither has one that ends before it starts.
struct TimeRange {
  FrameBound start, end;
  // Whether rows exactly at the end points count.
  bool include_start = true, include_end = true;
  // Whether the row that was valid at the start counts too: the last one before it, unless one lies exactly at the start. That is for
  // what holds until the next row comes, such as a quote, and needs a start. No row counts that the end leaves out.
  bool valid_at_start = false;
  // How old that row may be at the start. Without an offset it can have any age.
  FrameBound valid_for = {};
};
// What Query::FillGaps puts into the columns of the rows that it adds. All others are null.
struct GapOptions {
  std::vector<std::string> carry;  // the last value of the series that is not null
  std::vector<std::string> zero;
  // The longest time to carry a value, as in AsofOptions.
  FrameBound within;
};
namespace detail { struct QueryData; struct StreamData; struct QueryAccess; }

class QUIXOTE_EXPORT ResultStream {
 public:
  ~ResultStream();
  ResultStream(ResultStream&&) noexcept;
  ResultStream& operator=(ResultStream&&) noexcept;
  ResultStream(const ResultStream&) = delete;
  ResultStream& operator=(const ResultStream&) = delete;
  const Schema& schema() const&;
  Schema schema() const&& { return schema(); }
  std::optional<Batch> Next();
  bool WaitFor(std::chrono::milliseconds duration);
  void Close();
  // Unique identifier of this execution within its runtime (starts at 1; 0 if moved-from).
  // Remains valid after EOF or Close().
  uint64_t execution_id() const noexcept;
  std::optional<QueryProfile> profile() const;
 private:
  friend class Query;
  friend struct detail::QueryAccess;
  explicit ResultStream(std::unique_ptr<detail::StreamData> data);
  std::unique_ptr<detail::StreamData> data_;
};

class QUIXOTE_EXPORT Query {
 public:
  Query Filter(Expr predicate) const;
  Query Select(std::vector<Expr> expressions) const;
  Query Distinct() const;
  // Without keys all rows are one group, and the result has one row, also for an empty input. An aggregate can stand inside of
  // another expression, with constants and the names of the keys, as in Col("p").Sum().Divide(CountRows()).
  Query GroupBy(std::vector<Expr> keys, std::vector<Expr> aggregates) const;
  Query UnionAll(Query other) const;
  Query Intersect(Query other, bool all = false) const;
  Query Except(Query other, bool all = false) const;
  Query Join(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
             JoinType type = JoinType::Inner, std::optional<Expr> residual_filter = std::nullopt,
             std::string right_suffix = "_right") const;
  // The same for keys that have one name in both queries, as JOIN ... USING in SQL. The result has each key once, in its
  // place among the columns of this query: the value of the side that has the row, or of either in a full join.
  Query JoinUsing(Query right, std::vector<std::string> keys, JoinType type = JoinType::Inner,
                  std::optional<Expr> residual_filter = std::nullopt, std::string right_suffix = "_right") const;
  // Adds to each row the columns of the row of `right` with equal keys whose time is nearest, on the side
  // that `options` says, or nulls if there is none. Keeps all rows in their order. Of several rows with the
  // nearest time, takes the last one, or the first one if it looks forward. The keys can be empty.
  // `right` has to fit in memory, but needs no order.
  Query AsofJoin(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                 std::string left_time, std::string right_time, AsofOptions options = {}) const;
  // The same for keys that have one name in both queries. The result has each key once, and both times.
  Query AsofJoinUsing(Query right, std::vector<std::string> keys, const std::string& left_time, const std::string& right_time,
                      AsofOptions options = {}) const;
  // Adds to each row named aggregates over the rows of `right` with equal keys whose time lies in `range`
  // around its own. Keeps all rows in their order. FirstValue() and LastValue() take rows in the order of
  // time. `right` has to fit in memory, but needs no order. An expression can hold several aggregates; a column outside
  // of them is one of the row itself.
  Query WindowJoin(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                   std::string left_time, std::string right_time, std::vector<Expr> aggregates, TimeRange range) const;
  // Adds the rows that are missing in time series: between two times of a series, one for each step of `every`.
  // Keeps all rows as they are. A time that is not whole steps after the one before it is an error. The columns
  // `series` tell the series apart, and null is a series too. Rows without a time stay and count for nothing.
  Query FillGaps(std::string time, std::vector<std::string> series, FrameBound every, GapOptions options = {}) const;
  Query Window(std::vector<std::string> partition_by, std::vector<SortKey> order_by,
               std::vector<Expr> expressions, WindowFrame frame = {}) const;
  Query Limit(uint64_t rows, uint64_t offset = 0) const;
  Query Sort(std::vector<SortKey> keys) const;
  const Schema& schema() const& noexcept;
  Schema schema() const&& { return schema(); }
  std::string Explain() const;
  Table Collect(ExecutionOptions options = {}) const;
  ResultStream Stream(ExecutionOptions options = {}) const;
 private:
  friend struct detail::QueryAccess;
  explicit Query(std::shared_ptr<const detail::QueryData> data);
  std::shared_ptr<const detail::QueryData> data_;
};
}  // namespace quixote
