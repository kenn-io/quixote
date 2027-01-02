// SPDX-License-Identifier: MIT
#include "host_function.h"
#include "cancel_token.h"
#include "kernels.h"
#include "memory.h"
#include "profile.h"
#include "quixote/error.h"
#include <algorithm>
#include <mutex>
#include <optional>
#include <utility>

namespace quixote::detail {
namespace {
// The calls of one step in one execution. Contexts share it. One of them at a time takes rows
// and calls the host on a waiting thread, which it holds for the length of the call and no longer.
class CallStep {
 public:
  CallStep(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
           std::size_t contexts)
      : input_(std::move(input)), plan_(std::move(plan)), output_(std::move(output)), max_rows_(host_call_rows),
        while_calling_(contexts == 1 ? InvokeResult::OutputBlocked : InvokeResult::Waiting) {
    if (!input_->channel) throw EngineError(ErrorCode::Internal, "a call step requires an upstream channel");
  }

  InvokeResult Invoke(QueryState& query, const std::shared_ptr<CallStep>& self) {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    // No lock of this step may be held in a wake, nor when a batch is freed, which can wake the
    // runtime too. Either can run the cancel hook of a query in this thread, and that can be
    // RequestCancel() of this step.
    bool wake = false;
    Dropped dropped;
    CancelledTokens to_tell;
    const auto result = Prepare(wake, dropped, to_tell);
    // The others first: what goes here can wait for them.
    if (wake) query.Wake();
    to_tell.Tell();
    dropped = {};
    if (result) return *result;
    // Nobody else touches rows_ and position_ while calling_ is set.
    const auto position = position_, count = std::min(max_rows_, rows_->num_rows() - position);
    const auto budget = query.budget();
    BudgetResource resource(budget);
    KernelScratch scratch(&resource);
    auto arguments = Project(budget, &resource, scratch, plan_->call->arguments, Columns(*rows_), position, count, {});
    // This context can hold finished rows of another stage. They must not wait for the host.
    query.StartHostCall([self, &query, position, count, arguments = std::move(arguments)]() mutable {
      auto result = self->Call(query, std::move(arguments), count);
      std::optional<Batch> ready;
      if (result) ready = self->Extend(query, *result, position, count);
      result.reset();
      std::optional<Batch> used;
      {
        std::lock_guard lock(self->mutex_);
        self->ready_ = std::move(ready);
        ready.reset();  // Moving copies the reference. The last one must not go on this thread.
        self->position_ += count;
        if (self->position_ == self->rows_->num_rows()) used.swap(self->rows_);
        self->calling_ = false;
      }
      self->DropIfStopped();
      // Before the rows go. Their release function can wait for what the query does next.
      query.Wake();
      used.reset();
    });
    return while_calling_;
  }

  void RequestCancel() noexcept {
    CancelledTokens to_tell;
    std::shared_ptr<FunctionEvaluator> evaluator;
    {
      std::lock_guard lock(cancel_mutex_);
      if (std::exchange(cancelled_, true)) return;
      cancel_.Cancel(to_tell);
      evaluator = evaluator_;
    }
    to_tell.Tell();
    if (evaluator) evaluator->RequestCancel();
    evaluator.reset();
    DropIfStopped();
  }

 private:
  // What a context takes out of the step, to be destroyed without its locks.
  struct Dropped {
    std::optional<Batch> rows;
    std::shared_ptr<FunctionEvaluator> evaluator;
  };

  // Everything before a call. Returns nothing when this context is to make one: it has rows
  // then, and calling_ keeps the others away. Otherwise returns what the context does next.
  // `wake` says whether others can go on.
  std::optional<InvokeResult> Prepare(bool& wake, Dropped& dropped, CancelledTokens& to_tell) {
    std::lock_guard lock(mutex_);
    if (calling_) return while_calling_;
    {
      std::lock_guard out(output_->mutex);
      if (output_->failed) return InvokeResult::Cancelled;
      if (output_->stopped) return InvokeResult::Finished;
      // Start the next call only once the last result is taken, so that a LIMIT above finds
      // few calls it did not need.
      if (output_->batch) return output_->BlockProducer();
      if (ready_) {
        output_->CountOutput(ready_->num_rows());
        output_->PushBatch(std::move(*ready_));
        ready_.reset();
        output_->Notify();
        return InvokeResult::Ready;
      }
    }
    if (rows_ || TakeRows(wake, dropped.rows)) {
      calling_ = true;
      return {};
    }
    if (dropped.rows) return InvokeResult::Ready;
    if (!ended_) return InvokeResult::Waiting;
    const std::scoped_lock both(cancel_mutex_, output_->mutex);
    dropped.evaluator = std::move(evaluator_);
    cancel_.End(to_tell);
    output_->finished = true;
    output_->Notify();
    wake = true;
    return InvokeResult::Finished;
  }

  // A step whose rows nobody needs is not run again, but its query can go on for long. The host
  // gets its evaluator back when the last call is over.
  void DropIfStopped() noexcept {
    CancelledTokens to_tell;
    Dropped dropped;
    std::optional<Batch> ready;
    {
      const std::scoped_lock lock(mutex_, cancel_mutex_);
      if (calling_ || !output_->stopped) return;
      dropped.rows.swap(rows_);
      ready.swap(ready_);
      dropped.evaluator.swap(evaluator_);
      // RequestCancel() can still be on its way here, and finds nobody then.
      cancel_.Cancel(to_tell);
    }
    to_tell.Tell();
  }

  // With mutex_ held. Returns whether there are rows now. If not, `empty` can be a batch without
  // any, and ended_ says that no more will come.
  bool TakeRows(bool& wake, std::optional<Batch>& empty) {
    auto& source = *input_->channel;
    std::optional<Batch> batch;
    {
      std::lock_guard lock(source.mutex);
      batch = source.TakeBatch(&wake);
      ended_ = !batch && source.finished;
    }
    if (batch && !batch->num_rows()) empty.swap(batch);
    if (!batch) return false;
    if (output_->op) output_->op->Input(batch->num_rows());
    rows_ = std::move(batch);
    position_ = 0;
    return true;
  }

  [[noreturn]] void Reject(ErrorCode code, const std::string& what) const {
    throw EngineError(code, "host function '" + plan_->call->function->name + "' returned " + what);
  }

  // A cancel marks the query before RequestCancel() comes here, which can be on a busy thread.
  void CheckCancelled(const QueryState& query) const {
    if (cancelled_ || query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "host function call cancelled");
  }

  FunctionEvaluator& Open(const QueryState& query) {
    {
      std::lock_guard lock(cancel_mutex_);
      CheckCancelled(query);
      if (evaluator_) return *evaluator_;
    }
    auto evaluator = plan_->call->function->open({cancel_.token()});
    if (!evaluator) Reject(ErrorCode::Invalid, "no evaluator");
    if (!CallPlan::Claim(*evaluator)) Reject(ErrorCode::Invalid, "an evaluator that is already in use");
    // A cancel that came during the open found nobody to tell. Either this check sees it, or
    // it sees the evaluator.
    std::lock_guard lock(cancel_mutex_);
    CheckCancelled(query);
    evaluator_ = std::move(evaluator);
    return *evaluator_;
  }

  // Nothing when the query stopped needing rows meanwhile.
  std::optional<Batch> Call(const QueryState& query, Batch arguments, uint64_t rows) {
    try {
      auto result = [&] {
        const ApplicationCall call;
        return Open(query).Evaluate(arguments);
      }();
      if (output_->stopped) return {};
      const auto& fields = result.schema().fields;
      const auto& type = plan_->call->function->result;
      if (fields.size() != 1) Reject(ErrorCode::Type, std::to_string(fields.size()) + " columns instead of one");
      if (fields[0].type != type)
        Reject(ErrorCode::Type, fields[0].type.ToString() + " instead of " + type.ToString());
      if (result.num_rows() != rows)
        Reject(ErrorCode::Invalid, std::to_string(result.num_rows()) + " rows for " + std::to_string(rows));
      return result;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::Cancelled || !output_->stopped) throw;
      return {};
    }
  }

  Batch Extend(QueryState& query, const Batch& result, uint64_t position, uint64_t count) const {
    const auto budget = query.budget();
    BudgetResource resource(budget);
    const auto imported = ImportBatch(budget, &resource, result);
    std::pmr::vector<Column> columns(&resource);
    columns.reserve(plan_->schema.fields.size());
    for (const auto c : plan_->call->pass_through) {
      columns.push_back(Columns(*rows_)[c]);
      columns.back().offset += position;
    }
    columns.push_back(Columns(imported).front());
    return MakeSinkBatch(budget, plan_->schema, count, columns);
  }

  const std::shared_ptr<Input> input_;
  const std::shared_ptr<const BoundPlan> plan_;
  const std::shared_ptr<OutputState> output_;
  const uint64_t max_rows_;
  // What a context does while a call runs. A single one skips the stages in front, as with a full
  // output. It can turn out that nobody needs what it would read there, and an Arrow stream that
  // waits for new rows cannot be interrupted. One of several reads ahead, as it does without calls.
  const InvokeResult while_calling_;
  std::mutex mutex_;
  bool calling_ = false, ended_ = false;
  std::optional<Batch> rows_, ready_;
  uint64_t position_ = 0;
  // Apart from mutex_, because a cancel must not wait for the contexts.
  std::mutex cancel_mutex_;
  bool cancelled_ = false;
  CancelSource cancel_;  // For the host. It ends with the evaluator.
  std::shared_ptr<FunctionEvaluator> evaluator_;
};
}  // namespace

PreparedPipeline MakeCallPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                  std::shared_ptr<OutputState> output, std::size_t contexts, uint64_t limit) {
  auto* op = output->op;
  auto step = std::make_shared<CallStep>(std::move(input), std::move(plan), std::move(output), contexts);
  return {[op, step](QueryState& query, size_t) {
            ProfileScope scope(op);
            return step->Invoke(query, step);
          },
          limit, false, [step = std::weak_ptr(step)] {
            // A finished branch of a UNION ALL is gone already.
            if (const auto live = step.lock()) live->RequestCancel();
          }};
}
}  // namespace quixote::detail
