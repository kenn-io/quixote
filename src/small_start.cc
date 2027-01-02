// SPDX-License-Identifier: MIT
#include "small_start.h"

#include <algorithm>
#include <atomic>
#include <deque>
#include <mutex>
#include <optional>
#include <vector>

#include "pipeline.h"
#include "query.h"
#include "query_work.h"
#include "quixote/error.h"
#include "round_gate.h"
#include "shared_subplan.h"

namespace quixote::detail {
class SmallStart::Run {
 public:
  Run(const SmallStart& start, Invocation whole, uint64_t bytes)
      : source_(start.source_), limit_(start.limit_), output_(start.output_), collect_(start.collect_), contexts_(start.contexts_),
        few_(std::clamp<uint64_t>(bytes / kBytesForEach, 1, contexts_)), whole_(std::move(whole)), own_(contexts_), gate_(contexts_) {}

  InvokeResult Invoke(QueryState& query, size_t context) {
    if (again_.load(std::memory_order_acquire)) {
      if (query.WaitsToBeginAgain()) return InvokeResult::Ready;  // The runtime comes back with the memory.
      auto& invoke = own_[context];
      if (!invoke) invoke = whole_;
      return invoke(query, context);
    }
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (done_.load(std::memory_order_acquire)) return context || collect_ ? InvokeResult::Finished : HandOver(query);
    if (!begun_.load(std::memory_order_relaxed) && !begun_.exchange(true)) return Open(query, context);
    if (std::exchange(gate_.Held(context), false)) {
      if (query.MustBeginAgain()) gate_.Close();
      if (gate_.Leave()) return End(query);
    }
    if (context >= few_ || !gate_.Enter()) return InvokeResult::Waiting;
    auto result = InvokeResult::Ready;
    try {
      auto& invoke = own_[context];
      if (!invoke) invoke = small_.invoke;
      result = invoke(query, context);
    } catch (...) {
      // Any other error is one that the query would also have with more memory.
      if (query.IsTerminal() || !query.MustBeginAgain()) throw;
    }
    if (small_output_->sink_wake.exchange(false)) {
      std::lock_guard lock(small_output_->mutex);
      if (small_output_->table) gate_.Close();
    }
    const bool reads = query.HasOutstandingIO(context);
    // A step can have got by without the memory that it was refused. It would do better with the whole.
    if (query.MustBeginAgain()) gate_.Close();
    if (reads) {
      gate_.Held(context) = true;
      return InvokeResult::Waiting;
    }
    if (gate_.Leave()) return End(query);
    return result == InvokeResult::Finished ? InvokeResult::Waiting : result;  // The query ends with the result.
  }

  void RequestCancel() {
    std::shared_ptr<OutputState> output;
    std::shared_ptr<const std::function<void()>> cancel;
    {
      std::lock_guard lock(cancel_mutex_);
      cancelled_ = true;
      output = small_output_;
      cancel = cancel_;
    }
    if (output) output->Fail();
    if (cancel) (*cancel)();
  }

 private:
  // With a few megabytes for all, each context more only brings the query sooner to the point where it has to begin again.
  static constexpr uint64_t kBytesForEach = 2 << 20;
  // A query with more work, for one thread, hardly ever gets by with a small part. To try would only take processor time from others.
  // Lookups and small groupings in files of some million rows take less than a tenth of that.
  static constexpr double kMostSeconds = 0.5;

  InvokeResult Open(QueryState& query, size_t context) {
    const auto source = source_.lock();
    if (!source) throw EngineError(ErrorCode::Cancelled, "query cancelled");  // Nobody wants the result any more.
    if (IsMoreWork(*source, kMostSeconds)) return Again(query);
    auto output = std::make_shared<OutputState>();
    Set(output, PrepareQuery(*source, output, true, few_, limit_));
    // Then this pipeline is as good as the real one. Where only small queries run, nearly each of them gets its memory in the middle, and
    // to begin again each time would cost a third of all work. A stream does not go on: it would have to keep all of its rows.
    if (collect_ && few_ == contexts_) query.GoOnWithTheWhole();
    gate_.Open();
    // Nearly always the first context does this. Only if all have been woken before it ran, another one can come first, and then the
    // first one may sleep already.
    if (few_ > 1 || context) query.Wake();
    return InvokeResult::Ready;
  }
  // No context is inside, and the caller owns everything here.
  InvokeResult End(QueryState& query) {
    std::optional<Table> table;
    {
      std::lock_guard lock(small_output_->mutex);
      table.swap(small_output_->table);
    }
    // The query ends before the caller comes for the table, so its memory is that of the caller from now on. Otherwise it would count
    // nowhere until then. With many clients, a query that waited for its caller instead would cost half of the throughput.
    const auto handed_over = table && collect_ && !query.IsTerminal() ? query.TransferOutput(*table) : 0;
    if (table && query.EndSmallStart()) {
      if (collect_) {
        std::lock_guard lock(output_->mutex);
        if (output_->failed) return InvokeResult::Cancelled;
        output_->table = std::move(table);
        output_->handed_over = handed_over;
        output_->finished = true;
        output_->Notify();
      } else {
        rows_.assign(table->batches().begin(), table->batches().end());
      }
      done_.store(true, std::memory_order_release);
      if (contexts_ > 1) query.Wake();
      return InvokeResult::Ready;
    }
    table.reset();
    return Again(query);
  }
  // The query waits for the whole of its memory, and has nothing then. No context is inside, and the caller owns everything here.
  InvokeResult Again(QueryState& query) {
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    std::ranges::fill(own_, Invocation());
    Set(nullptr, {});
    query.BeginAgain();
    begun_again.fetch_add(1, std::memory_order_relaxed);
    again_.store(true, std::memory_order_release);
    {
      // The caller can sleep already. If the query waits for memory now, the caller has to look now and then: see WaitForOutput.
      std::lock_guard lock(output_->mutex);
      output_->changed.notify_all();
    }
    if (contexts_ > 1) query.Wake();
    return InvokeResult::Ready;
  }
  // Gives the caller of a stream as many batches as there is room for. Only the first context does this.
  InvokeResult HandOver(QueryState& query) {
    std::lock_guard lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    // From then on a batch is the caller's, like a table, so the query can end before the caller comes for the last one. Other streams
    // wait for that. With many clients there would be hundreds of them, and whoever gives out memory looks at each open stream.
    for (; !rows_.empty() && !output_->Full(); rows_.pop_front()) {
      if (!rows_.front().num_rows()) continue;
      query.TransferOutput(rows_.front());
      output_->PushBatch(std::move(rows_.front()));
    }
    const bool all = rows_.empty();
    if (all) output_->finished = true;
    output_->Notify();
    return all ? InvokeResult::Finished : output_->BlockProducer();
  }
  void Set(std::shared_ptr<OutputState> output, PreparedPipeline pipeline) {
    const auto cancel = pipeline.cancel_sources ? std::make_shared<const std::function<void()>>(pipeline.cancel_sources) : nullptr;
    bool cancelled;
    {
      std::lock_guard lock(cancel_mutex_);
      small_output_.swap(output);
      cancel_ = cancel;
      cancelled = cancelled_;
    }
    small_ = std::move(pipeline);
    if (!cancelled) return;
    if (small_output_) small_output_->Fail();
    if (cancel) (*cancel)();
  }

  const std::weak_ptr<const QueryData> source_;
  const uint64_t limit_;
  const std::shared_ptr<OutputState> output_;
  const bool collect_;
  const size_t contexts_, few_;
  const Invocation whole_;
  PreparedPipeline small_;
  std::shared_ptr<OutputState> small_output_;
  std::vector<Invocation> own_;  // Each context runs its own copy, first of the small pipeline and then of the real one.
  RoundGate gate_;
  std::deque<Batch> rows_;  // Of a stream, once it has all of them: those that its caller has not got yet.
  std::atomic<bool> begun_{false}, done_{false}, again_{false};
  std::mutex cancel_mutex_;
  std::shared_ptr<const std::function<void()>> cancel_;
  bool cancelled_ = false;
};

SmallStart::SmallStart(std::weak_ptr<const QueryData> source, std::shared_ptr<OutputState> output, bool collect, size_t contexts, uint64_t limit)
    : source_(std::move(source)), output_(std::move(output)), contexts_(contexts), limit_(limit), collect_(collect) {}
SmallStart::~SmallStart() = default;
Invocation SmallStart::Begin(Invocation whole, uint64_t bytes) {
  auto run = std::make_shared<Run>(*this, std::move(whole), bytes);
  std::lock_guard lock(mutex_);
  if (cancelled_) run->RequestCancel();
  run_ = run;
  return [run = std::move(run)](QueryState& query, size_t context) { return run->Invoke(query, context); };
}
void SmallStart::RequestCancel() {
  std::shared_ptr<Run> run;
  {
    std::lock_guard lock(mutex_);
    cancelled_ = true;
    run = run_;
  }
  if (run) run->RequestCancel();
}
}  // namespace quixote::detail
