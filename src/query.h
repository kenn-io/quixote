// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <mutex>
#include <span>
#include <utility>
#include "quixote/query.h"
#include "sink.h"

namespace quixote::detail {
struct Input;
struct HostFunction;
struct UnreadColumn;
enum class NoValues : uint8_t;
enum class SetKind;
// Private completion handle: Python polls the same collecting sink used by C++.
class Collection {
 public:
  ~Collection();
  Collection(Collection&&) noexcept;
  Collection& operator=(Collection&&) noexcept;
  bool WaitFor(std::chrono::milliseconds duration);
  Table Finish();
  // How many bytes the table from Finish() takes, without storage that it shares with others.
  uint64_t HandedOver() const;
  void Cancel();
  // Cancels it from any thread, also while another one is in Finish().
  std::function<void()> Canceller() const;
  void Close();
 private:
  friend struct QueryAccess;
  explicit Collection(std::unique_ptr<StreamData> data);
  std::unique_ptr<StreamData> data_;
};
struct FramedExpressions;
// The stream and its transferred Arrow cursor share the completed snapshot.
class ProfileCompletion {
 public:
  void Publish(std::shared_ptr<const QueryProfile> result) {
    std::lock_guard lock(mutex_);
    result_ = std::move(result);
  }
  std::shared_ptr<const QueryProfile> Get() const {
    std::lock_guard lock(mutex_);
    return result_;
  }
 private:
  mutable std::mutex mutex_;
  std::shared_ptr<const QueryProfile> result_;
};
// A type for the values of `type` and of every type that is SameValues with it: any inner field can be null,
// except the key of a map, and the keys of a map can be in any order.
Type WithNullableFields(const Type& type);
// Whether two types differ only in which inner fields can be null, their metadata, the name of the item of a
// list, or in whether the keys of a map are sorted.
bool SameValues(const Type&, const Type&);
struct QueryAccess {
  static std::shared_ptr<ProfileCompletion> Completion(const ResultStream&);
  static Query SetOperation(const Query& left, const Query& right, SetKind);
  // In a mean over time the last value holds until `held_until`, which can lie after the end of the range: rows can be left out because nobody knew them by then.
  static Query WindowJoin(const Query& left, const Query& right, std::vector<std::string> left_keys, std::vector<std::string> right_keys, std::string left_time,
                          std::string right_time, std::vector<Expr> aggregates, TimeRange range, std::optional<FrameBound> held_until = {});
  // The rows of `seed`, then those that `step` makes from the rows added last, again and again
  // until it adds none. Columns have the seed's names and types. With `distinct`, a row that is
  // there already is not added again. `expected_rows` is an estimate of what `step` reads in a round.
  static Query Iterate(const Query& seed, const std::function<Query(const Query& working)>& step, bool distinct,
                       std::optional<double> expected_rows = {});
  // Whether any part of the plan of `query` takes rows from `source`, a query that has them from outside.
  static bool Reads(const Query& query, const Query& source);
  static Query SingleRow(const Query& query);
  // The same as Explain(), for a run with this memory limit instead of the one of the session. See ExecutionOptions.
  static std::string Explain(const Query& query, std::optional<uint64_t> memory_limit);
  // The same as Filter() with each of the predicates in turn. That would copy the plan with all predicates before it for each
  // one, and keep all copies.
  static Query Filter(const Query& query, std::vector<Expr> predicates);
  // The same as GroupBy(), for who knows whether there are very many groups, see BoundPlan::many_groups.
  static Query GroupBy(const Query& query, std::vector<Expr> keys, std::vector<Expr> aggregates, std::optional<bool> many);
  // Window functions with frames of their own over the same partitions and order, and so one sort.
  static Query Window(const Query& query, std::vector<std::string> partitions, std::vector<SortKey> order,
                      std::vector<FramedExpressions> calls);
  // Adds the column `name` with the results of a host function, in a plan step of its own.
  static Query Call(const Query& query, std::shared_ptr<const HostFunction> function,
                    std::vector<Expr> arguments, std::string name);
  // A row for each element of a list. Each named column, a list, holds the elements instead, and the other columns
  // repeat. With more than one, the lists of a row go side by side and the shorter ones end with nulls. A row whose
  // lists are all empty or null gives no rows, or with `keep_empty` one with nulls. The order of rows and elements
  // stays. `position` names an Int64 column to add, if it is not empty: the place of each element in its list, from 1.
  static Query Unnest(const Query& query, std::vector<std::string> columns, bool keep_empty = false, std::string position = {});
  // The same rows, with a schema that lets every column hold nulls.
  static Query Nullable(const Query& query);
  // The same rows, of a file of which the planner has seen so many before the first filter, and so many that passed it.
  static Query WithSeen(const Query& query, std::pair<uint32_t, uint32_t> seen);
  // The same rows with these names, metadata and nullability. The types have to be the same.
  static Query WithSchema(const Query& query, Schema schema);
  // The same rows, marked as read whole by one of several readers (QueryData::read_whole).
  static Query ReadWhole(const Query& query);
  // The same rows, of data that have these columns besides (UnreadOf).
  static Query WithUnread(const Query& query, std::shared_ptr<const std::vector<UnreadColumn>> unread);
  // The columns that cannot be read of the files or the Arrow data that this query reads as they are, or null.
  static std::shared_ptr<const std::vector<UnreadColumn>> UnreadOf(const Query& query);
  // The same rows. If the last step of `query` is a join that keeps left rows, they come out in the order in which they came,
  // and the matches of each stand together, in memory and on disk.
  static Query KeepOrder(const Query& query);
  // The same rows. But if a left row of the inner or left join that is the last step of `query` has a second partner, the query fails
  // with `message`.
  static Query OnePartner(const Query& query, std::string message);
  // The same query, whose last step is a join, with another plan for that.
  static Query WithJoin(const Query& query, const std::function<void(struct JoinPlan&)>& change);
  // Thread-safe cancellation of a running stream; safe to call after the stream is gone.
  static std::function<void()> CancelHandle(const ResultStream&);
  static bool BelongsTo(const Session& session, const Query& query);
  static Query Make(const Session&, std::shared_ptr<Input>);
  // With `stored`, for a table that later queries read: see OutputState::stored.
  static Collection StartCollect(const Query&, const ExecutionOptions& = {}, bool stored = false);
  // `on_stop` runs once if the query fails or is cancelled, on any thread and before it has ended. It must not throw.
  static ResultStream StartStream(const Query&, const ExecutionOptions& = {}, std::function<void()> on_stop = {});
  // Ends a stream whose rows nobody wants any more. Throws the error of its query, if that has failed before.
  static void End(ResultStream&);
  static const Schema& OutputSchema(const Query&);
  // Whether no row of the query can have a null in this column, by the schema, the metadata of the files or the buffers of a table.
  // False if a look at the rows would have to tell.
  static bool HasNoNulls(const Query&, std::string_view column);
  // The same as ScanPlan::HasNoValues(). This looks at the nulls of a table in memory.
  static NoValues HasNoValues(const Query&, std::string_view column);
  static const struct QueryData& Data(const Query&);
  static const std::shared_ptr<const struct QueryData>& Share(const Query&);
  static Query Of(std::shared_ptr<const struct QueryData>);
  static SinkExecution StartSink(const Query&, SinkFactory, std::size_t preparations, const ExecutionOptions& = {},
                                 SinkOverlap overlap = {});
};
// The parts in order, as a balanced tree so that many of them do not nest deeply.
Query UnionAllInOrder(std::span<const Query> parts);
}  // namespace quixote::detail
