// SPDX-License-Identifier: MIT
#include "small_start.h"

#include <algorithm>
#include <atomic>
#include <mutex>
#include <optional>
#include <vector>

#include "round_gate.h"

namespace quixote::detail {
class SmallStart::Run {
 public:
  Run(std::shared_ptr<OutputState> output, bool collect, size_t contexts, uint64_t bytes, Prepare prepare)
      : output_(std::move(output)), collect_(collect), contexts_(contexts), few_(std::clamp<uint64_t>(bytes / kBytesForEach, 1, contexts)), prepare_(std::move(prepare)) {}

  void Begin(Invocation whole) {
    whole_ = std::move(whole);
    own_.resize(contexts_);
    gate_.emplace(contexts_);
  }

  InvokeResult Invoke(QueryState& query, size_t context) {
    if (again_.load(std::memory_order_acquire)) {
      if (query.WaitsToBeginAgain()) return InvokeResult::Ready;  // The runtime comes back with the memory.
      auto& invoke = own_[context];
      if (!invoke) invoke = whole_;
      return invoke(query, context);
    }
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (done_.load(std::memory_order_acquire)) return context || collect_ ? InvokeResult::Finished : HandOver();
    if (!begun_.load(std::memory_order_relaxed) && !begun_.exchange(true)) return Open(query);
    if (std::exchange(gate_->Held(context), false)) {
      if (query.MustBeginAgain()) gate_->Close();
      if (gate_->Leave()) return End(query);
    }
    if (context >= few_ || !gate_->Enter()) return InvokeResult::Waiting;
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
      if (small_output_->table) gate_->Close();
    }
    const bool reads = query.HasOutstandingIO(context);
    // A step can have got by without the memory that it was refused. It would do better with the whole.
    if (query.MustBeginAgain()) gate_->Close();
    if (reads) {
      gate_->Held(context) = true;
      return InvokeResult::Waiting;
    }
    if (gate_->Leave()) return End(query);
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

  InvokeResult Open(QueryState& query) {
    auto output = std::make_shared<OutputState>();
    Set(output, prepare_(output, few_));
    gate_->Open();
    if (few_ > 1) query.Wake();
    return InvokeResult::Ready;
  }
  // No context is inside, and the caller owns everything here.
  InvokeResult End(QueryState& query) {
    std::optional<Table> table;
    {
      std::lock_guard lock(small_output_->mutex);
      table.swap(small_output_->table);
    }
    if (table) {
      query.EndSmallStart();
      if (collect_) {
        std::lock_guard lock(output_->mutex);
        if (output_->failed) return InvokeResult::Cancelled;
        output_->table = std::move(table);
        output_->finished = true;
        output_->Notify();
      } else {
        rows_ = std::move(table);
      }
      done_.store(true, std::memory_order_release);
      if (contexts_ > 1) query.Wake();
      return InvokeResult::Ready;
    }
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    std::ranges::fill(own_, Invocation());
    Set(nullptr, {});
    query.BeginAgain();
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
  InvokeResult HandOver() {
    std::lock_guard lock(output_->mutex);
    if (output_->failed) return InvokeResult::Cancelled;
    const auto& batches = rows_->batches();
    while (next_ < batches.size() && !output_->Full()) {
      if (batches[next_].num_rows()) output_->PushBatch(batches[next_]);
      ++next_;
    }
    const bool all = next_ == batches.size();
    if (all) {
      rows_.reset();  // The caller has the last one, and its memory with it.
      output_->finished = true;
    }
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

  const std::shared_ptr<OutputState> output_;
  const bool collect_;
  const size_t contexts_, few_;
  const Prepare prepare_;
  Invocation whole_;
  PreparedPipeline small_;
  std::shared_ptr<OutputState> small_output_;
  std::vector<Invocation> own_;  // Each context runs its own copy, first of the small pipeline and then of the real one.
  std::optional<RoundGate> gate_;
  std::optional<Table> rows_;  // Of a stream, once it has all of them, and how many of its batches the caller has got.
  size_t next_ = 0;
  std::atomic<bool> begun_{false}, done_{false}, again_{false};
  std::mutex cancel_mutex_;
  std::shared_ptr<const std::function<void()>> cancel_;
  bool cancelled_ = false;
};

SmallStart::SmallStart(std::shared_ptr<OutputState> output, bool collect, size_t contexts, uint64_t bytes, Prepare prepare)
    : run_(std::make_shared<Run>(std::move(output), collect, contexts, bytes, std::move(prepare))) {}
SmallStart::~SmallStart() = default;
Invocation SmallStart::Wrap(Invocation whole) {
  run_->Begin(std::move(whole));
  return [run = run_](QueryState& query, size_t context) { return run->Invoke(query, context); };
}
void SmallStart::RequestCancel() { run_->RequestCancel(); }
}  // namespace quixote::detail
