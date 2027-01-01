// SPDX-License-Identifier: MIT
#include "filtered_collect.h"
#include "expression_reuse.h"
#include "masked_projection.h"
#include "table_input.h"
#include "task_trace.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstring>
#include <mutex>
#include <optional>
#include <utility>

namespace quixote::detail {
namespace {
constexpr uint64_t kRowsPerInvocation = 32768;
constexpr uint64_t kFewRows = 2048;  // For fewer, a search for what the expressions share takes longer than it saves.
constexpr uint64_t kOutputBytes = 1 << 20;
constexpr uint64_t kOutputRows = kOutputBytes / sizeof(int64_t);
// After a batch was too large, so many must fit before the next ones get larger again.
constexpr int kBatchesBeforeGrowth = 4;

class FilteredCollect {
 public:
  FilteredCollect(std::shared_ptr<BudgetResource> resource,
      std::shared_ptr<QueryBudget> budget, const Input& input,
      std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
      std::size_t contexts)
      : resource_(std::move(resource)), budget_(std::move(budget)),
        output_resource_(std::make_shared<BudgetResource>(budget_)),
        plan_(std::move(plan)), output_(std::move(output)),
        input_(budget_->state()->ledger, *input.table, resource_.get()),
        masked_(SupportsMaskedProjection(*plan_)),
        repeated_(masked_ || input_.table().num_rows() < kFewRows ? nullptr : RepeatedParts::Find(*plan_)),
        locals_(resource_.get()) {
    locals_.reserve(contexts);
    const auto each = input_.table().num_rows() / contexts;
    const auto extra = input_.table().num_rows() % contexts;
    const auto batches = input_.table().batches();
    std::size_t batch = 0;
    uint64_t begin = 0;
    for (std::size_t i = 0; i < contexts; ++i) {
      auto& local = locals_.emplace_back(resource_.get());
      local.batch = batch;
      local.begin = begin;
      local.remaining = each + (i < extra);
      auto remaining = local.remaining;
      while (remaining) {
        const auto count = std::min(remaining, batches[batch].num_rows() - begin);
        remaining -= count;
        begin += count;
        if (begin == batches[batch].num_rows()) { ++batch; begin = 0; }
      }
    }
    if (masked_ && each > kRowsPerInvocation) {
      const auto& state = *budget_->state();
      std::lock_guard lock(state.ledger->mutex);
      const auto available = state.Room();
      WorkingBound chunks(available);
      chunks.Add(input_.table().num_rows() / kOutputRows);
      chunks.Add(contexts);
      WorkingBound needed(available);
      needed.Add(input_.table().num_rows(), sizeof(int64_t));
      needed.Add(contexts, 2 * kOutputBytes);
      needed.Add(chunks.bytes(), 3 * (sizeof(Column) + sizeof(Batch)));
      coalesced_ = needed.bytes() < available;
    }
  }

  uint64_t WorkingBytes() const {
    const uint64_t limit = budget_->state()->limit;
    if (!masked_) return limit;
    const auto rows = input_.table().num_rows();
    WorkingBound batches(limit);
    if (coalesced_) {
      batches.Add(rows / kOutputRows);
    } else {
      batches.Add(input_.table().batches().size());
      batches.Add(rows / kRowsPerInvocation + (rows % kRowsPerInvocation != 0));
    }
    batches.Add(locals_.size());
    if (batches.bytes() == limit) return limit;
    WorkingBound total(limit);
    total.Add(rows, sizeof(int64_t));
    // Covers local growth overlap, or retained local capacities plus final merge.
    total.Add(batches.bytes(), 3 * (sizeof(Column) + sizeof(Batch)));
    // A growing mask vector may retain its old allocation during reserve.
    total.Add(locals_.size(), 2 * ((kRowsPerInvocation + 63) / 64) * sizeof(uint64_t));
    if (coalesced_) total.Add(locals_.size(), 2 * kOutputBytes);
    return total.bytes();
  }

  InvokeResult Invoke(QueryState& query, std::size_t index) {
    auto& local = locals_[index];
    if (local.done || local.waits_since == wakes_.load(std::memory_order_acquire)) return InvokeResult::Waiting;
    local.scratch.query = &query;
    if (!local.remaining) return coalesced_ ? FinishTail(query, local) : Complete(query, local);
    const auto batches = input_.table().batches();
    while (local.begin == batches[local.batch].num_rows()) {
      ++local.batch;
      local.begin = 0;
    }
    const auto& batch = batches[local.batch];
    const auto count = std::min({local.max_rows, local.remaining,
                                 batch.num_rows() - local.begin});
    const auto columns = Columns(batch);
    { ProfileScope scan(output_->scan_op); }  // Comes before the filter in the profile.
    if (coalesced_) {
      ProjectCoalesced(local, columns, count);
    } else {
      std::optional<Batch> result;
      if (masked_) {
        result = ProjectMasked(budget_, *plan_, columns, local.begin, count, local.masks, output_->filter_op);
      } else {
        TakeRoom(local);
        if (repeated_ && !local.scratch.reuse)
          KeptResults::Attach(local.scratch, *repeated_, resource_.get(), budget_->state(), locals_.size());
        try {
          const KeptResults::SameColumns same(local.scratch);
          const auto selection = SelectRows(local.scratch, *plan_, columns, local.begin, count,
                                            local.selection, output_->filter_op);
          if (!selection.empty()) {
            // Later it would be too late to take the rows again.
            if (local.batches.size() == local.batches.capacity()) local.batches.reserve(2 * local.batches.size() + 1);
            result = Project(budget_, resource_.get(), local.scratch,
                *plan_, columns, local.begin, count, Selection{selection});
          }
        } catch (const EngineError& error) {
          // Texts that the expressions build can be too large for so many rows. The rows belong to this context, and
          // nothing outside of it has happened yet. So it takes them again, a quarter of them at a time.
          if (error.code() != ErrorCode::ResourceLimit) throw;
          local.max_rows = std::max<uint64_t>(count / 4, 1);
          local.fitting = 0;
          if (count > 1) {
            LeaveRoom(query, local);
            return InvokeResult::Ready;
          }
          const auto next = WaitForRoom(local);
          if (!next) throw;
          return *next;
        }
        // The other contexts need the memory of long texts.
        const bool cut = local.max_rows < kRowsPerInvocation;
        for (auto& slot : local.scratch.slots) {
          if (cut) slot.ResetBuilt(0);
          else slot.ResetBuilt();
          slot.strings.clear();
        }
        // Without larger batches again, one long text would slow down all that follow.
        if (cut && ++local.fitting == kBatchesBeforeGrowth) {
          local.max_rows = std::min(2 * local.max_rows, kRowsPerInvocation);
          local.fitting = 0;
        }
        if (waiting_.load(std::memory_order_relaxed)) LeaveRoom(query, local);
      }
      if (result) {
        if (output_->op) {
          output_->filter_op->Output(result->num_rows());
          output_->op->Input(result->num_rows());
          output_->op->Output(result->num_rows());
        }
        local.batches.push_back(std::move(*result));
      }
    }
    if (output_->scan_op) {
      output_->scan_op->Input(count);
      output_->scan_op->Output(count);
      output_->filter_op->Input(count);
    }
    local.begin += count;
    local.remaining -= count;
    return local.remaining || (coalesced_ && local.filled) ? InvokeResult::Ready : Complete(query, local);
  }

 private:
  struct Local {
    explicit Local(std::pmr::memory_resource* resource)
        : scratch(resource), selection(resource), masks(resource), batches(resource) {}
    std::size_t batch = 0;
    uint64_t begin = 0, remaining = 0;
    uint64_t max_rows = kRowsPerInvocation;
    int fitting = 0;  // How many batches of max_rows have fit since it changed.
    bool has_room = false;      // Whether it has memory to work with, also between its steps.
    bool new_room = false;      // Whether it took that for the present batch and has nothing left from others.
    uint64_t alone_since = 0;   // The value of rooms_ when it took it, if nobody else had any.
    uint64_t waits_since = 0;   // It waits for memory as long as this is wakes_.
    bool done = false;
    KernelScratch scratch;
    std::pmr::vector<uint32_t> selection;
    std::pmr::vector<uint64_t> masks;
    std::pmr::vector<Batch> batches;
    MutableBuffer values, tail;
    uint64_t filled = 0, copied = 0;
  };

  // Each context works with memory for its rows and keeps that for the next ones. So a batch can be too large only because
  // of what the others have at that moment. Smaller batches help at first. But a context with short texts gets down to one
  // row within microseconds, while another one still fills the memory with rows that will not fit either. So a context
  // for which even one row is too large gives its memory back and waits until the others have done the same. It is an
  // error only if nobody else had memory all the time. Somebody always goes on: a context waits only while another one
  // has memory, and that one comes back here after its batch.
  void TakeRoom(Local& local) {
    local.new_room = !local.has_room;
    if (local.has_room) return;
    std::lock_guard lock(room_mutex_);
    local.has_room = true;
    ++rooms_;
    local.alone_since = ++have_room_ == 1 ? rooms_ : 0;
  }

  void LeaveRoom(QueryState& query, Local& local) {
    FreeScratch(local);
    {
      std::lock_guard lock(room_mutex_);
      if (std::exchange(local.has_room, false)) --have_room_;
      if (!waiting_.load(std::memory_order_relaxed)) return;
      waiting_.store(false, std::memory_order_relaxed);
      wakes_.fetch_add(1, std::memory_order_release);
    }
    query.Wake();
  }

  // After one row was too large. Nothing if it was too large for the whole query.
  std::optional<InvokeResult> WaitForRoom(Local& local) {
    FreeScratch(local);
    std::lock_guard lock(room_mutex_);
    local.has_room = false;
    --have_room_;
    if (local.new_room && local.alone_since == rooms_) return {};
    if (!have_room_) return InvokeResult::Ready;
    waiting_.store(true, std::memory_order_relaxed);
    local.waits_since = wakes_.load(std::memory_order_relaxed);
    return InvokeResult::Waiting;
  }

  void FreeScratch(Local& local) {
    local.scratch = KernelScratch(resource_.get());
    std::pmr::vector<uint32_t>(resource_.get()).swap(local.selection);
  }

  void PushBatch(Local& local, MutableBuffer values, uint64_t rows) {
    output_->CountOutput(rows);
    const std::array<Column, 1> columns{{{std::move(values).Freeze(), {}, 0}}};
    local.batches.push_back(MakeBatch(budget_, plan_->schema, rows, columns));
  }

  void ProjectCoalesced(Local& local, std::span<const Column> input, uint64_t count) {
    const auto selected = SelectProjectionMasks(*plan_, input, local.begin, count, local.masks, output_->filter_op);
    if (!selected) return;
    if (output_->op) {
      output_->filter_op->Output(selected);
      output_->op->Input(selected);
    }
    if (!local.values.size()) local.values = MutableBuffer::Allocate(budget_, kOutputBytes);
    const auto& expr = *plan_->values[0];
    const auto& left = input[expr.left->column];
    const auto& right = input[expr.right->column];
    const auto* x = left.values.data() + (left.offset + local.begin) * 8;
    const auto* y = right.values.data() + (right.offset + local.begin) * 8;
    CheckMaskedSums(expr, x, y, count, local.masks.data());
    const auto free = kOutputRows - local.filled;
    if (selected > free) {
      uint64_t needed = free;
      std::size_t word = 0;
      while (needed > static_cast<uint64_t>(std::popcount(local.masks[word])))
        needed -= std::popcount(local.masks[word++]);
      auto suffix = local.masks[word];
      for (uint64_t i = 0; i < needed; ++i) suffix &= suffix - 1;
      const auto prefix = local.masks[word] ^ suffix;
      local.masks[word] = prefix;
      const auto prefix_rows = word * 64 + 64 - std::countl_zero(prefix);
      AddMaskedInt64(x, y, prefix_rows, local.masks.data(), free,
          local.values.data() + local.filled * 8);
      PushBatch(local, std::move(local.values), kOutputRows);
      std::fill_n(local.masks.begin(), word, uint64_t{0});
      local.masks[word] = suffix;
      local.values = MutableBuffer::Allocate(budget_, kOutputBytes);
      local.filled = selected - free;
      AddMaskedInt64(x, y, count, local.masks.data(), local.filled, local.values.data());
    } else {
      AddMaskedInt64(x, y, count, local.masks.data(), selected,
          local.values.data() + local.filled * 8);
      local.filled += selected;
      if (local.filled == kOutputRows) {
        PushBatch(local, std::move(local.values), kOutputRows);
        local.filled = 0;
      }
    }
  }

  InvokeResult FinishTail(QueryState& query, Local& local) {
    if (local.filled) {
      if (!local.tail.size()) local.tail = MutableBuffer::Allocate(budget_, local.filled * 8);
      const auto count = std::min(kRowsPerInvocation, local.filled - local.copied);
      std::memcpy(local.tail.data() + local.copied * 8,
          local.values.data() + local.copied * 8, count * 8);
      local.copied += count;
      if (local.copied != local.filled) return InvokeResult::Ready;
      PushBatch(local, std::move(local.tail), local.filled);
      local.values = MutableBuffer{};
      local.filled = 0;
    }
    return Complete(query, local);
  }

  InvokeResult Complete(QueryState& query, Local& local) {
    local.done = true;
    LeaveRoom(query, local);
    // The last context acquires all other contexts' completed output here.
    std::lock_guard lock(finish_mutex_);
    if (++finished_ == locals_.size()) {
      std::size_t count = 0;
      for (const auto& part : locals_) count += part.batches.size();
      std::pmr::vector<Batch> batches(output_resource_.get());
      batches.reserve(count);
      for (auto& part : locals_) {
        for (auto& batch : part.batches) batches.push_back(std::move(batch));
        part.batches.clear();
      }
      auto table = MakeTable(plan_->schema, output_resource_, std::move(batches));
      std::lock_guard output_lock(output_->mutex);
      if (!output_->failed) {
        output_->table.emplace(std::move(table));
        QUIXOTE_TRACE(task_trace::MarkQuery(task_trace::Kind::output_publish);)
        output_->Notify();
      }
    }
    // Collection transfers held storage before releasing admission.
    return InvokeResult::Waiting;
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> output_resource_;
  std::shared_ptr<const BoundPlan> plan_;
  std::shared_ptr<OutputState> output_;
  TableInputLease input_;
  bool masked_;
  const std::unique_ptr<const RepeatedParts> repeated_;
  bool coalesced_ = false;
  std::pmr::vector<Local> locals_;
  std::mutex room_mutex_;
  std::size_t have_room_ = 0;          // How many contexts have memory to work with,
  uint64_t rooms_ = 0;                 // and how often one has taken some. Both under the mutex.
  std::atomic<bool> waiting_{false};   // Whether a context waits for memory.
  std::atomic<uint64_t> wakes_{1};     // How often those that waited were woken. They change under the mutex.
  std::mutex finish_mutex_;
  std::size_t finished_ = 0;
};
}

Invocation MakeFilteredCollect(std::shared_ptr<Input> input,
    std::shared_ptr<const BoundPlan> plan, std::shared_ptr<OutputState> output,
    std::size_t contexts) {
  struct Lazy {
    enum class Phase { Pending, Building, Ready };
    std::atomic<Phase> phase{Phase::Pending};
    std::shared_ptr<FilteredCollect> value;
  };
  return [input = std::move(input), plan = std::move(plan), output = std::move(output),
          contexts, lazy = std::make_shared<Lazy>()](QueryState& query, std::size_t index) {
    if (lazy->phase.load(std::memory_order_acquire) != Lazy::Phase::Ready) {
      {
        QUIXOTE_TRACE(task_trace::InitializationScope initialization(true);)
        auto pending = Lazy::Phase::Pending;
        if (!lazy->phase.compare_exchange_strong(pending, Lazy::Phase::Building,
                std::memory_order_relaxed)) return InvokeResult::Waiting;
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_owner);)
        auto budget = query.budget();
        auto resource = std::make_shared<BudgetResource>(budget);
        auto created = std::allocate_shared<FilteredCollect>(ResourceAllocator<FilteredCollect>(resource),
            resource, std::move(budget), *input, plan, output, contexts);
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_constructed);)
        query.RestrictWorkingMemory(created->WorkingBytes());
        lazy->value = std::move(created);
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::initialization_built);)
        lazy->phase.store(Lazy::Phase::Ready, std::memory_order_release);
      }
      query.Wake();
    }
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    return lazy->value->Invoke(query, index);
  };
}
}
