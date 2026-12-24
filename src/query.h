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
enum class SetKind;
// Private completion handle: Python polls the same collecting sink used by C++.
class Collection {
 public:
  ~Collection();
  Collection(Collection&&) noexcept;
  Collection& operator=(Collection&&) noexcept;
  bool WaitFor(std::chrono::milliseconds duration);
  Table Finish();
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
struct QueryAccess {
  static std::shared_ptr<ProfileCompletion> Completion(const ResultStream&);
  static Query SetOperation(const Query& left, const Query& right, SetKind);
  // The rows of `seed`, then those that `step` makes from the rows added last, again and again
  // until it adds none. Columns have the seed's names and types. With `distinct`, a row that is
  // there already is not added again.
  static Query Iterate(const Query& seed, const std::function<Query(const Query& working)>& step, bool distinct);
  static Query SingleRow(const Query& query);
  // Window functions with frames of their own over the same partitions and order, and so one sort.
  static Query Window(const Query& query, std::vector<std::string> partitions, std::vector<SortKey> order,
                      std::vector<FramedExpressions> calls);
  // Adds the column `name` with the results of a host function, in a plan step of its own.
  static Query Call(const Query& query, std::shared_ptr<const HostFunction> function,
                    std::vector<Expr> arguments, std::string name);
  // The same rows, with a schema that lets every column hold nulls.
  static Query Nullable(const Query& query);
  // The same rows, marked as read whole by one of several readers (QueryData::read_whole).
  static Query ReadWhole(const Query& query);
  // Thread-safe cancellation of a running stream; safe to call after the stream is gone.
  static std::function<void()> CancelHandle(const ResultStream&);
  static bool BelongsTo(const Session& session, const Query& query);
  static Query Make(const Session&, std::shared_ptr<Input>);
  static Collection StartCollect(const Query&, ExecutionOptions = {});
  static ResultStream StartStream(const Query&, ExecutionOptions = {});
  static const Schema& OutputSchema(const Query&);
  static const struct QueryData& Data(const Query&);
  static SinkExecution StartSink(const Query&, SinkFactory, std::size_t preparations, ExecutionOptions = {},
                                 SinkOverlap overlap = {});
};
// The parts in order, as a balanced tree so that many of them do not nest deeply.
Query UnionAllInOrder(std::span<const Query> parts);
}  // namespace quixote::detail
