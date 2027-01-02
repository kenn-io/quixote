// SPDX-License-Identifier: MIT
#include "profile.h"
#include "native_thread_id.h"
#include <algorithm>
#include <chrono>
#include <ctime>
#include <cstring>
#include <random>
#if defined(_WIN32)
#include "win32.h"
#endif

namespace quixote::detail {
namespace {
uint64_t Wall() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count();
}
// Count string storage only when it lives outside the string object.
size_t StringBytes(const std::string& value) {
  auto data = reinterpret_cast<uintptr_t>(value.data());
  auto object = reinterpret_cast<uintptr_t>(&value);
  return data - object < sizeof(value) ? 0 : value.capacity() + 1;
}
}  // namespace
uint64_t QueryProfiler::ThreadCpu() {
#if defined(_WIN32)
  uint64_t nanos = 0;
  win32::ThreadCpuNanos(nanos);
  return nanos;
#else
  timespec value{};
  clock_gettime(CLOCK_THREAD_CPUTIME_ID, &value);
  return uint64_t(value.tv_sec) * 1000000000 + value.tv_nsec;
#endif
}
void ProfileMaximum(uint64_t& value, uint64_t sample) {
  std::atomic_ref ref(value);
  auto current = ref.load(std::memory_order_relaxed);
  while (current < sample && !ref.compare_exchange_weak(current, sample, std::memory_order_relaxed)) {}
}
QueryProfiler::QueryProfiler(std::shared_ptr<MemoryLedger> ledger, size_t cpu_threads, size_t io_threads, size_t query_threads,
                             std::optional<double> estimated_seconds)
    : origin(Wall()), metadata_(ledger, sizeof(QueryProfiler)) {
  result_.lease_.ledger_ = std::move(ledger);
  result_.start_unix_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count();
  result_.cpu_threads = cpu_threads;
  result_.io_threads = io_threads;
  result_.query_threads = query_threads;
  result_.estimated_cpu_ns = static_cast<uint64_t>(std::min(estimated_seconds.value_or(0), 1e9) * 1e9);
  std::random_device random;
  constexpr char digits[] = "0123456789abcdef";
  result_.trace_id.resize(32);
  for (size_t i = 0; i < 32; i += 8) {
    uint32_t word = random();
    for (unsigned j = 0; j < 8; ++j, word >>= 4)
      result_.trace_id[i + 7 - j] = digits[word & 15];
  }
}
ProfileSlot* QueryProfiler::Operator(std::string name, std::string detail) {
  // Of a query that prepares a part of its plan while it runs. Admit() has charged only what was there before.
  if (auto& lease = result_.lease_; lease.working_ && !lease.Reserve(sizeof(OperatorProfile) + StringBytes(name) + StringBytes(detail)))
    throw EngineError(ErrorCode::ResourceLimit, "operator profile exceeds query budget");
  const auto id = static_cast<uint32_t>(slots_.size());
  auto& slot = slots_.emplace_back(std::make_unique<ProfileSlot>(*this, OperatorProfile{
      .id = id, .name = std::move(name), .detail = std::move(detail), .start_ns = UINT64_MAX}));
  slot_bytes_ += sizeof(ProfileSlot) + StringBytes(slot->op.name) + StringBytes(slot->op.detail);
  metadata_.Resize(sizeof(QueryProfiler) + StringBytes(result_.trace_id) + slot_bytes_ +
                   slots_.capacity() * sizeof(slots_.front()));
  return slot.get();
}
void ProfileScope::Start(const char* name, ProfilePhase phase) {
  if (!name && phase == ProfilePhase::Work && Current() == slot_) {
    // The enclosing scope already owns this interval, including its children.
    slot_ = nullptr;
    return;
  }
  child_wall_ = child_cpu_ = 0;
  name_ = name;
  phase_ = phase;
  previous_ = current_;
  current_ = this;
  start_ = Wall() - slot_->owner.origin;
  // The outer scope measures this operator's CPU. A nested phase needs
  // a separate CPU reading only if it can still publish its own trace span.
  cpu_ = previous_ && previous_->slot_ == slot_ && (!name || slot_->owner.TraceFull())
      ? UINT64_MAX : QueryProfiler::ThreadCpu();
}
void ProfileScope::End() {
  const auto cpu = cpu_ == UINT64_MAX ? 0 : QueryProfiler::ThreadCpu() - cpu_;
  Finish(Wall() - slot_->owner.origin, cpu);
}
void ProfileScope::SwitchWork(ProfileSlot& next) {
  if (slot_ == &next) return;
  if (!slot_) {
    slot_ = &next;
    Start(nullptr, ProfilePhase::Work);
    return;
  }
  const auto cpu = QueryProfiler::ThreadCpu();
  const auto wall = Wall() - slot_->owner.origin;
  Finish(wall, cpu - cpu_);
  slot_ = &next;
  if (Current() == &next) {
    slot_ = nullptr;
    return;
  }
  current_ = this;
  start_ = wall;
  cpu_ = cpu;
  child_wall_ = child_cpu_ = 0;
}
void ProfileScope::Finish(uint64_t end, uint64_t cpu) {
  auto elapsed = end - start_;
  current_ = previous_;
  auto& op = slot_->op;
  if (previous_ && previous_->slot_ == slot_) {
    // The enclosing interval charges this operator. Only time spent in a
    // different operator below this scope needs to be excluded from it.
    previous_->child_wall_ += child_wall_;
    previous_->child_cpu_ += child_cpu_;
  } else {
    if (previous_) {
      previous_->child_wall_ += elapsed;
      previous_->child_cpu_ += cpu;
    }
    ProfileSlot::Add(op.wall_ns, elapsed - child_wall_);
    ProfileSlot::Add(op.cpu_ns, cpu - child_cpu_);
    std::atomic_ref first(op.start_ns);
    auto observed = first.load(std::memory_order_relaxed);
    while (start_ < observed &&
           !first.compare_exchange_weak(observed, start_, std::memory_order_relaxed)) {}
    ProfileMaximum(op.end_ns, end);
  }
  switch (phase_) {
    case ProfilePhase::Build: ProfileSlot::Add(op.build_ns, elapsed); break;
    case ProfilePhase::Probe: ProfileSlot::Add(op.probe_ns, elapsed); break;
    case ProfilePhase::Spill: ProfileSlot::Add(op.spill_ns, elapsed); break;
    case ProfilePhase::Read: ProfileSlot::Add(op.io_reads, 1); [[fallthrough]];
    case ProfilePhase::Write:
      ProfileSlot::Add(op.io_ns, elapsed);
      ProfileSlot::Add(op.io_bytes, bytes);
      break;
    case ProfilePhase::Fused: slot_->fused.store(true, std::memory_order_relaxed); break;
    case ProfilePhase::Work: break;
  }
  if (name_) slot_->owner.Span(name_, op.id, start_, end, cpu, rows, bytes);
}
uint64_t QueryProfiler::SnapshotBase() const {
  // Slot strings move to the snapshot. Charge their backing storage until handoff.
  return sizeof(QueryProfile) + StringBytes(result_.trace_id) + sizeof(TraceSpan) +
         slots_.size() * sizeof(OperatorProfile) + slot_bytes_ - slots_.size() * sizeof(ProfileSlot);
}

uint64_t QueryProfiler::Reservation(uint64_t plan, uint64_t limit) const {
  WorkingBound bound(limit);
  bound.Add(plan);
  bound.Add(SnapshotBase());
  bound.Add(std::min<uint64_t>(limit / 16, capacity * (sizeof(Event) + sizeof(TraceSpan) + 64)));
  return bound.bytes();
}

void QueryProfiler::Admit(const std::shared_ptr<QueryBudget>& budget) {
  auto& lease = result_.lease_;
  const auto state = budget->state();
  const auto limit = std::min<uint64_t>(capacity, state->limit / 16 / (sizeof(Event) + sizeof(TraceSpan) + 64));
  const auto blocks = (limit + block_size - 1) / block_size;
  // The shared control block and object also survive EOF. Charge their exact
  // allocation now so publishing a full or memory-limited snapshot cannot fail.
  result_.memory_limit = state->limit;
  snapshot_resource_ = std::make_shared<BudgetResource>(budget);
  snapshot_ = std::allocate_shared<QueryProfile>(ResourceAllocator<QueryProfile>(snapshot_resource_));
  lease.working_ = state;
  if (!lease.Reserve(SnapshotBase() - sizeof(QueryProfile) + blocks * sizeof(Block))) {
    lease.working_.reset();
    throw EngineError(ErrorCode::ResourceLimit, "operator profile exceeds query budget");
  }
  blocks_ = std::make_unique<Block[]>(blocks);
  record_limit_.store(limit, std::memory_order_relaxed);
}

QueryProfiler::Event* QueryProfiler::Grow(size_t block) {
  std::lock_guard lock(grow_mutex_);
  const auto limit = record_limit_.load(std::memory_order_relaxed);
  if (block * block_size >= limit) return nullptr;
  while (allocated_blocks_ <= block) {
    const auto start = allocated_blocks_ * block_size;
    const auto count = std::min(block_size, limit - start);
    if (!result_.lease_.Reserve(count * sizeof(Event))) {
      record_limit_.store(start, std::memory_order_relaxed);
      return nullptr;
    }
    auto events = std::unique_ptr<Event[]>(new (std::nothrow) Event[count]);
    if (!events) {
      result_.lease_.ReleaseWorking(count * sizeof(Event));
      record_limit_.store(start, std::memory_order_relaxed);
      return nullptr;
    }
    blocks_[allocated_blocks_++].data.store(events.release(), std::memory_order_release);
  }
  return blocks_[block].data.load(std::memory_order_relaxed);
}

void QueryProfiler::Span(const char* name, uint32_t op, uint64_t start, uint64_t end,
                         uint64_t cpu, uint64_t rows, uint64_t bytes) {
  const auto index = next_.fetch_add(1, std::memory_order_relaxed);
  if (index >= record_limit_.load(std::memory_order_relaxed)) return;
  const auto block = index / block_size;
  auto* events = blocks_[block].data.load(std::memory_order_acquire);
  if (!events) events = Grow(block);
  if (events) events[index % block_size] = {name, op, uint32_t(NativeThreadID()), start, end, cpu, rows, bytes};
}

uint64_t QueryProfiler::Now() const { return Wall() - origin; }

void QueryProfiler::Seal() {
  // All accepted tasks have drained. Keep the event blocks charged while
  // constructing the public vectors, then transfer only their retained capacity.
  result_.total_wall_ns = Now();
  result_.total_cpu_ns = task_cpu.load(std::memory_order_relaxed);
  auto& lease = result_.lease_;
  auto snapshot = std::move(snapshot_);
  uint64_t retained = StringBytes(result_.trace_id);
  size_t n = 0;
  // Queued cancellations have no working grant. Their only payload is the
  // prepared operator tree and query root. Charge that output before copying.
  if (!lease.working_) {
    lease.Export(SnapshotBase());
    if (!snapshot) {
      snapshot_resource_.reset();
      snapshot = std::make_shared<QueryProfile>();
    }
    if (!snapshot_resource_) retained += sizeof(QueryProfile);
  }
  result_.operators.reserve(slots_.size());
  retained += result_.operators.capacity() * sizeof(OperatorProfile);
  for (auto& slot : slots_) {
    auto& op = slot->op;
    if (op.start_ns == UINT64_MAX) op.start_ns = 0;
    if (slot->fused.load(std::memory_order_relaxed)) {
      op.name = "FilterAggregate";
      op.detail = "partial sum";
    }
    result_.total_spilled_bytes += op.spill_bytes_written;
    retained += StringBytes(op.name) + StringBytes(op.detail);
    result_.operators.push_back(std::move(op));
  }
  if (lease.working_) {
    const auto available = lease.Available();
    const auto recorded = std::min<uint64_t>(next_.load(), record_limit_.load());
    uint64_t snapshot_bytes = 0;
    for (; n < recorded; ++n) {
      const auto& event = blocks_[n / block_size].data.load(std::memory_order_relaxed)[n % block_size];
      // Allow for the library's string capacity rounding, including its terminator.
      const auto bytes = sizeof(TraceSpan) + 2 * (std::strlen(event.name) + 1) + sizeof(std::string);
      if (bytes > available - snapshot_bytes) break;
      snapshot_bytes += bytes;
    }
    if (!lease.Reserve(snapshot_bytes)) n = 0;
  }
  result_.spans.reserve(n + 1);
  retained += result_.spans.capacity() * sizeof(TraceSpan);
  result_.spans.push_back({1, 0, 0, uint32_t(NativeThreadID()), "Query", 0, result_.total_wall_ns, result_.total_cpu_ns});
  for (size_t i = 0; i < n; ++i) {
    const auto& e = blocks_[i / block_size].data.load(std::memory_order_relaxed)[i % block_size];
    auto& span = result_.spans.emplace_back(2 + slots_.size() + i, 2ULL + e.op, e.op, e.tid, e.name,
                                           e.start, e.end, e.cpu, e.rows, e.bytes);
    retained += StringBytes(span.name);
  }
  result_.spans_dropped = next_.load() - n;
  result_.peak_working_bytes = peak_working;
  result_.peak_reserved_bytes = peak_reserved;
  result_.peak_spilled_bytes = peak_spill;
  blocks_.reset();
  lease.Export(retained);
  if (snapshot_resource_) snapshot_resource_->Export();
  *snapshot = std::move(result_);
  snapshot_ = std::move(snapshot);
  snapshot_resource_.reset();
  metadata_.Resize(sizeof(QueryProfiler) + slots_.size() * sizeof(ProfileSlot) +
                   slots_.capacity() * sizeof(slots_.front()));
}
}  // namespace quixote::detail
