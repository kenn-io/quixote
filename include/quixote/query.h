// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include "quixote/batch.h"
#include "quixote/expression.h"
#include "quixote/runtime.h"

namespace quixote {
namespace detail { struct Input; }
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
// What one execution needs from a table registered with
// Session::FromSource(schema, open).
struct ScanRequest {
  // Positions in the registered schema, without repeats. The source's schema and
  // its batches must hold exactly these columns in this order. Empty when only
  // the number of rows matters.
  std::vector<std::size_t> columns;

  // Bounds on the values that can pass the query's filter, at most one range for
  // each integer or date column, never for UInt64. Both ends are inclusive and fit
  // the column's type, and min <= max. An absent end is open. Dates use their
  // stored numbers: days for Date32, milliseconds for Date64.
  struct Range {
    std::size_t column;  // Position in the registered schema.
    std::optional<int64_t> min, max;
  };
  // A source may skip rows outside any of these ranges or with a null in such a
  // column, and no others. It may also ignore them: the query filters every row.
  std::vector<Range> ranges;
};
struct ExecutionOptions {
  std::optional<uint64_t> memory_limit;
  std::optional<std::size_t> max_contexts;
  bool profile = false;
};
enum class JoinType : uint8_t { Inner, Left, LeftSemi, LeftAnti, Cross, Right, Full, RightSemi, RightAnti };
struct SortKey {
  std::string name;
  bool descending = false;
  bool nulls_first = false;
};
namespace detail { struct QueryData; struct StreamData; struct QueryAccess; }

class QUIXOTE_EXPORT ResultStream {
 public:
  ~ResultStream();
  ResultStream(ResultStream&&) noexcept;
  ResultStream& operator=(ResultStream&&) noexcept;
  ResultStream(const ResultStream&) = delete;
  ResultStream& operator=(const ResultStream&) = delete;
  const Schema& schema() const;
  std::optional<Batch> Next();
  bool WaitFor(std::chrono::milliseconds duration);
  void Close();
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
  Query GroupBy(std::vector<Expr> keys, std::vector<Expr> aggregates) const;
  Query UnionAll(Query other) const;
  Query Intersect(Query other, bool all = false) const;
  Query Except(Query other, bool all = false) const;
  Query Join(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
             JoinType type = JoinType::Inner, std::optional<Expr> residual_filter = std::nullopt,
             std::string right_suffix = "_right") const;
  Query Window(std::vector<std::string> partition_by, std::vector<SortKey> order_by,
               std::vector<Expr> expressions) const;
  Query Limit(uint64_t rows, uint64_t offset = 0) const;
  Query Sort(std::vector<SortKey> keys) const;
  const Schema& schema() const noexcept;
  std::string Explain() const;
  Table Collect(ExecutionOptions options = {}) const;
  ResultStream Stream(ExecutionOptions options = {}) const;
 private:
  friend struct detail::QueryAccess;
  explicit Query(std::shared_ptr<const detail::QueryData> data);
  std::shared_ptr<const detail::QueryData> data_;
};
}  // namespace quixote
