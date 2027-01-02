// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <mutex>
#include "memory.h"
#include <memory>
#include "quixote/profile.h"

namespace quixote::detail {
// Keep numeric fields in the same order for JSON and native language bindings.
template<class F> void VisitProfileMetrics(const OperatorProfile& p, F emit) {
#define FIELD(x) emit(#x, p.x)
  FIELD(rows_in); FIELD(rows_out); FIELD(batches_in); FIELD(batches_out);
  FIELD(wall_ns); FIELD(cpu_ns); FIELD(io_reads); FIELD(io_bytes); FIELD(io_ns);
  FIELD(row_groups_total); FIELD(row_groups_pruned); FIELD(bloom_filter_row_groups_pruned); FIELD(bloom_filters_omitted);
  FIELD(pages_total); FIELD(pages_pruned);
  FIELD(runtime_filter_rows_in); FIELD(runtime_filter_rows_pruned);
  FIELD(build_rows); FIELD(probe_rows); FIELD(build_ns); FIELD(probe_ns); FIELD(spill_bytes_written); FIELD(spill_bytes_read);
  FIELD(spill_ns); FIELD(peak_working_bytes); FIELD(start_ns); FIELD(end_ns);
#undef FIELD
}
template<class F> void VisitProfileMetrics(const QueryProfile& p, F emit) {
#define FIELD(x) emit(#x, p.x)
  FIELD(total_wall_ns); FIELD(total_cpu_ns); FIELD(start_unix_ns); FIELD(peak_working_bytes);
  FIELD(peak_reserved_bytes); FIELD(peak_spilled_bytes); FIELD(total_spilled_bytes); FIELD(memory_limit);
  FIELD(cpu_threads); FIELD(io_threads); FIELD(query_threads); FIELD(estimated_cpu_ns); FIELD(spans_dropped);
#undef FIELD
}
template<class F> void VisitProfileMetrics(const TraceSpan& p, F emit) {
#define FIELD(x) emit(#x, p.x)
  FIELD(span_id); FIELD(parent_span_id); FIELD(operator_id); FIELD(thread_id);
  FIELD(start_ns); FIELD(end_ns); FIELD(cpu_ns); FIELD(rows); FIELD(bytes);
#undef FIELD
}

class QueryProfiler;
struct ProfileSlot {
  ProfileSlot(QueryProfiler& owner, OperatorProfile op) : owner(owner), op(std::move(op)) {}
  QueryProfiler& owner;
  OperatorProfile op;
  std::atomic<bool> fused{false};
  void Parent(ProfileSlot* parent) {
    // A shared materialization appears once, under its first consumer.
    if (parent && !op.parent_id) op.parent_id = parent->op.id;
  }
  static void Add(uint64_t& target, uint64_t delta) noexcept {
    std::atomic_ref(target).fetch_add(delta, std::memory_order_relaxed);
  }
  void Input(uint64_t n) { Add(op.rows_in, n); Add(op.batches_in, 1); }
  void BuildInput(uint64_t n) { Input(n); Add(op.build_rows, n); }
  void ProbeInput(uint64_t n) { Input(n); Add(op.probe_rows, n); }
  void Output(uint64_t n) { Add(op.rows_out, n); Add(op.batches_out, 1); }
};
enum class ProfilePhase { Work, Fused, Build, Probe, Spill, Read, Write };
class ProfileScope {
 public:
  ProfileScope(ProfileSlot* slot, const char* name = nullptr, ProfilePhase phase = ProfilePhase::Work)
      : slot_(slot) { if (slot) Start(name, phase); }
  ~ProfileScope() { if (slot_) End(); }
  ProfileScope(const ProfileScope&) = delete;
  // Consecutive work phases on one worker have a single clock boundary.
  void SwitchWork(ProfileSlot& next);
  static ProfileSlot* Current() { return current_ ? current_->slot_ : nullptr; }
  uint64_t rows = 0, bytes = 0;
 private:
  void Start(const char* name, ProfilePhase phase);
  void End();
  void Finish(uint64_t end, uint64_t cpu);
  static inline thread_local ProfileScope* current_ = nullptr;
  ProfileSlot* slot_;
  ProfileScope* previous_;
  const char* name_;
  ProfilePhase phase_;
  uint64_t start_, cpu_, child_wall_, child_cpu_;
};
class QueryProfiler {
 public:
  QueryProfiler(std::shared_ptr<MemoryLedger> ledger, size_t cpu_threads, size_t io_threads, size_t query_threads,
                std::optional<double> estimated_seconds);
  uint64_t Reservation(uint64_t plan, uint64_t limit) const;
  void Admit(const std::shared_ptr<QueryBudget>& budget);
  // The query has got more. Under the mutex of the ledger.
  void Grew(uint64_t limit) noexcept { peak_reserved = result_.memory_limit = limit; }
  void Seal();
  ProfileSlot* Operator(std::string name, std::string detail = {});
  uint64_t Now() const;
  static uint64_t ThreadCpu();
  bool TraceFull() const {
    return next_.load(std::memory_order_relaxed) >= record_limit_.load(std::memory_order_relaxed);
  }
  std::atomic<uint64_t> task_cpu{0};
  std::shared_ptr<const QueryProfile> TakeSnapshot() { return std::move(snapshot_); }
  void Span(const char* name, uint32_t op, uint64_t start, uint64_t end,
            uint64_t cpu, uint64_t rows, uint64_t bytes);
  const uint64_t origin;
  uint64_t peak_working = 0, peak_reserved = 0, peak_spill = 0, live_spill = 0;
 private:
  // Pointers are published once. Only the first writer to a block takes a lock.
  struct Event {
    const char* name;
    uint32_t op, tid;
    uint64_t start, end, cpu, rows, bytes;
  };
  struct Block {
    std::atomic<Event*> data{nullptr};
    ~Block() { delete[] data.load(std::memory_order_relaxed); }
  };
  static constexpr size_t capacity = 65536, block_size = 128;
  uint64_t SnapshotBase() const;
  Event* Grow(size_t block);
  QueryProfile result_;
  std::shared_ptr<BudgetResource> snapshot_resource_;
  std::shared_ptr<QueryProfile> snapshot_;
  MetadataCharge metadata_;
  size_t slot_bytes_ = 0;
  std::vector<std::unique_ptr<ProfileSlot>> slots_;
  std::unique_ptr<Block[]> blocks_;
  size_t allocated_blocks_ = 0;
  std::mutex grow_mutex_;
  std::atomic<size_t> record_limit_{0};
  std::atomic<uint64_t> next_{0};
};
void ProfileMaximum(uint64_t& value, uint64_t sample);
}  // namespace quixote::detail
