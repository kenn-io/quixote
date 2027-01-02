// SPDX-License-Identifier: MIT
// WriteVortex runs as a query sink: the batch waiting for Vortex stays charged
// to the writing query, and at most one push or close is in flight.
#include <algorithm>
#include <atomic>
#include <numeric>
#include <mutex>
#include <optional>

#include "batch.h"
#include "cancel_token.h"
#include "kernels.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "quixote/vortex.h"
#include "runtime.h"
#include "shared_subplan.h"
#include "sink.h"
#include "vortex/file_sink.h"
#include "vortex/publish.h"
#include "vortex/write.h"

namespace quixote::detail::vortex {
namespace {
// A scan feeding a sink can keep small decimals in private 4/8-byte storage.
// Vortex receives Arrow data, so widen those columns to decimal128 first.
Batch Publishable(const std::shared_ptr<QueryBudget>& budget, BudgetResource* scratch, Batch batch) {
  const auto columns = Columns(batch);
  if (std::none_of(columns.begin(), columns.end(), [](const Column& c) { return c.value_width != 0; })) return batch;
  std::pmr::vector<uint32_t> rows(batch.num_rows(), scratch);
  std::iota(rows.begin(), rows.end(), 0U);
  std::vector<Column> widened(columns.begin(), columns.end());
  for (std::size_t i = 0; i < widened.size(); ++i)
    if (widened[i].value_width) widened[i] = GatherColumn(budget, batch.schema().fields[i], columns[i], rows);
  return MakeBatch(budget, batch.schema(), batch.num_rows(), widened);
}

class Writer final : public QuerySink {
 public:
  Writer(const Schema& schema, const std::string& path, bool overwrite, std::function<bool()> cancel_check)
      : output_(path, overwrite),
        session_(SharedSession({})),
        sink_(*session_, output_.path(), schema, output_.target()),
        cancel_check_(std::move(cancel_check)) {}

  void Bind(std::shared_ptr<QueryBudget> budget) {
    budget_ = std::move(budget);
    scratch_ = std::make_shared<BudgetResource>(budget_);
  }

  // The single preparation context takes one batch at a time; widening runs
  // outside the locks, and the batch stays charged to the query throughout.
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t) override {
    std::optional<Batch> taken;
    {
      std::scoped_lock lock(mutex_, output.mutex);
      if (pending_) return InvokeResult::Waiting;
      if (output.batch) {
        taken = std::move(output.batch);
        output.batch.reset();
      } else if (output.finished) {
        finished_ = true;
      } else {
        return InvokeResult::Waiting;
      }
    }
    if (taken) {
      if (auto* op = ProfileScope::Current()) op->Input(taken->num_rows());
      auto ready = Publishable(budget_, scratch_.get(), std::move(*taken));
      std::lock_guard lock(mutex_);
      pending_ = std::move(ready);
    }
    query.Wake();
    return taken ? InvokeResult::Ready : InvokeResult::Finished;
  }

  InvokeResult Write(QueryState& query, std::size_t index) override {
    std::unique_lock lock(mutex_);
    if (in_flight_) return InvokeResult::Waiting;
    if (pending_) {
      in_flight_ = true;
      auto batch = *std::exchange(pending_, std::nullopt);
      // A query that has ended drops the batch at once. That can run host code.
      lock.unlock();
      query.StartIO(index, [this, &query, batch = std::move(batch)] {
        if (IsCancelled()) throw EngineError(ErrorCode::Cancelled, "Vortex write cancelled");
        sink_.Push(batch);
        if (auto* op = ProfileScope::Current()) op->Output(batch.num_rows());
        Done(query);
      });
      query.Wake();
      return InvokeResult::Waiting;
    }
    if (!finished_) return InvokeResult::Waiting;
    if (published_) return InvokeResult::Finished;
    in_flight_ = true;
    if (!closed_) {
      // Closing encodes the rows that Vortex still holds, so it runs beside work that a LIMIT cut off. The file must
      // not appear before that work has ended.
      query.StartIO(index, [this, &query] {
        if (IsCancelled()) throw EngineError(ErrorCode::Cancelled, "Vortex write cancelled");
        sink_.Close();
        if (query.IsLastTask()) return Publish(query);
        {
          std::lock_guard done(mutex_);
          closed_ = true;
        }
        Done(query);
      });
    } else {
      query.StartPublish(index, [this, &query] { Publish(query); });
    }
    return InvokeResult::Waiting;
  }

  void RequestCancel() noexcept override { cancelled_ = true; }

 private:
  // Closing can take a while; a cancellation or failure that arrived meanwhile must not publish.
  void Publish(QueryState& query) {
    if (IsCancelled() || query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "Vortex write cancelled");
    output_.Publish();
    query.MarkPublished();
    {
      std::lock_guard done(mutex_);
      published_ = true;
      in_flight_ = false;
    }
    query.FinishOutput();
  }
  void Done(QueryState& query) {
    {
      std::lock_guard lock(mutex_);
      in_flight_ = false;
    }
    query.Wake();
  }
  bool IsCancelled() const { return cancelled_ || (cancel_check_ && cancel_check_()); }
  // Declared first so it is destroyed last: an aborted sink's file is removed.
  TemporaryPath output_;
  std::shared_ptr<const SessionHandle> session_;
  FileSink sink_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> scratch_;
  std::mutex mutex_;
  std::optional<Batch> pending_;
  bool finished_ = false, in_flight_ = false, closed_ = false, published_ = false;
  std::atomic<bool> cancelled_{false};
  std::function<bool()> cancel_check_;
};

}  // namespace

namespace {
bool HasTextLeaf(const Type& type) {
  if (!type.is_nested()) return type.is_text() || type.is_binary();
  for (const auto& field : type.fields())
    if (HasTextLeaf(field.type)) return true;
  return false;
}
}  // namespace

SinkExecution StartWrite(const Query& query, const std::string& path, VortexWriteOptions options,
                         ExecutionOptions execution, std::function<bool()> cancelled) {
  const auto& schema = QueryAccess::OutputSchema(query);
  // Vortex returns string and binary values inside nested columns as Arrow
  // views, which Quixote's Arrow import converts only at the top level. Refuse
  // them rather than write a file that cannot be scanned.
  for (const auto& field : schema.fields)
    if (field.type.is_nested() && HasTextLeaf(field.type))
      throw EngineError(ErrorCode::NotImplemented,
                        "Vortex nested columns with string or binary values are not supported yet: column " +
                            field.name);
  detail::RuntimeAccess::CheckOpen(detail::QueryAccess::Data(query).binding);
  if (execution.cancel.cancelled() || (cancelled && cancelled()))
    throw EngineError(ErrorCode::Cancelled, "Vortex write cancelled");
  if (detail::CancelSource::HasSource(execution.cancel)) {
    cancelled = [prev = std::move(cancelled), token = execution.cancel] {
      return token.cancelled() || (prev && prev());
    };
  }
  auto writer = std::make_shared<Writer>(schema, path, options.overwrite, std::move(cancelled));
  return QueryAccess::StartSink(query, [writer](const Schema&, std::shared_ptr<QueryBudget> budget, std::size_t) {
    writer->Bind(std::move(budget));
    return writer;
  }, 1, execution, {.profile_name = "VortexWrite"});
}
}  // namespace quixote::detail::vortex

namespace quixote {
void WriteVortex(const Query& query, const std::string& path, VortexWriteOptions options, ExecutionOptions execution) {
  execution.profile = false;
  detail::vortex::StartWrite(query, path, options, execution).Finish();
}

QueryProfile WriteVortexWithProfile(const Query& query, const std::string& path, VortexWriteOptions options,
                                    ExecutionOptions execution) {
  execution.profile = true;
  return detail::vortex::StartWrite(query, path, options, execution).Finish().value();
}
}  // namespace quixote
