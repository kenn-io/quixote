// SPDX-License-Identifier: MIT
#include "memory.h"
#include <thread>
#include "profile.h"

#include <algorithm>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <span>
#include <string_view>
#include <utility>
#ifndef _WIN32
#include <pthread.h>
#endif

#include "host_defaults.h"
#include "large_pages.h"
#include "quixote/error.h"
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
#include <fcntl.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace quixote::detail {
constinit LargePageAccount large_page_account;

namespace {

#ifndef _WIN32
std::atomic<uint64_t> g_fork_epoch{0};
void OnForkChild() noexcept {
  g_fork_epoch.fetch_add(1, std::memory_order_relaxed);
}
#endif

uint64_t Add(uint64_t a, uint64_t b) {
  if (b > std::numeric_limits<uint64_t>::max() - a) {
    throw EngineError(ErrorCode::ResourceLimit, "memory accounting overflow");
  }
  return a + b;
}

uint64_t Add(std::atomic<uint64_t>& counter, uint64_t bytes, std::memory_order order = std::memory_order_relaxed) {
  auto old = counter.load(std::memory_order_relaxed);
  uint64_t next;
  do { next = Add(old, bytes); }
  while (!counter.compare_exchange_weak(old, next, order, std::memory_order_relaxed));
  return next;
}

template <class Atomic>
void RecordPeak(Atomic& counter, uint64_t value) {
  auto peak = counter.load(std::memory_order_relaxed);
  while (peak < value && !counter.compare_exchange_weak(peak, value, std::memory_order_relaxed)) {}
}

void CheckAlignment(std::size_t alignment) {
  if (alignment == 0 || (alignment & (alignment - 1)) != 0) {
    throw EngineError(ErrorCode::Invalid, "alignment must be a positive power of two");
  }
}

std::shared_ptr<BudgetState> State(const std::shared_ptr<QueryBudget>& budget) {
  if (!budget) throw EngineError(ErrorCode::Invalid, "missing query budget");
  return budget->state();
}

void ReleaseLocked(BudgetState& state, uint64_t bytes, bool exported) noexcept {
  if (exported) {
    state.ledger->held.fetch_sub(bytes, std::memory_order_seq_cst);
  } else {
    state.ReleaseWorking(bytes);
  }
}

void ExportLocked(BudgetState& state, uint64_t bytes) {
  auto& counters = state.ledger->counters;
  const auto held = Add(state.ledger->held, bytes);
  state.ReleaseWorking(bytes);
  counters.peak_held_bytes = std::max(counters.peak_held_bytes, held);
}

}  // namespace

uint64_t CurrentForkEpoch() noexcept {
#ifndef _WIN32
  // Two threads can both come first. Then a fork counts twice, which does no harm.
  static constinit std::atomic<bool> registered{false};
  if (!registered.load(std::memory_order_acquire)) {
    (void)pthread_atfork(nullptr, nullptr, OnForkChild);
    registered.store(true, std::memory_order_release);
  }
  return g_fork_epoch.load(std::memory_order_relaxed);
#else
  return 0;
#endif
}

MemoryStats MemoryLedger::stats() const {
  std::lock_guard lock(mutex);
  auto result = counters;
  result.working_live_bytes = Working();
  result.peak_working_bytes = std::max(result.working_live_bytes, peak_working.load(std::memory_order_relaxed));
  result.metadata_logical_bytes = metadata_logical.load(std::memory_order_relaxed);
  result.held_bytes = held.load(std::memory_order_relaxed);
  result.kept_bytes = pages ? pages->kept() : 0;
  return result;
}

uint64_t MemoryLedger::Working() const {
  std::lock_guard lock(budgets_mutex_);
  uint64_t bytes = 0;
  for (const auto* budget : budgets_) bytes += budget->Used();
  return bytes;
}
void MemoryLedger::Register(const BudgetState* budget) {
  std::lock_guard lock(budgets_mutex_);
  budgets_.push_back(budget);
}
void MemoryLedger::Unregister(const BudgetState* budget) noexcept {
  std::lock_guard lock(budgets_mutex_);
  std::erase(budgets_, budget);
}

void MemoryLedger::ReserveSpill(uint64_t bytes, bool optional) {
  std::lock_guard lock(mutex);
  const auto pending = Add(reserved_spill_bytes, bytes);
  if (max_spill_bytes && Add(counters.spilled_bytes, pending) > (optional ? max_spill_bytes / 2 : max_spill_bytes))
    throw EngineError(ErrorCode::ResourceLimit, "runtime spill byte limit exceeded");
  Add(counters.total_spilled_bytes, pending);
  reserved_spill_bytes = pending;
}

void MemoryLedger::FinishWrite(uint64_t reserved, uint64_t written, ProfileSlot* op) noexcept {
  std::lock_guard lock(mutex);
  reserved_spill_bytes -= reserved;
  counters.total_spilled_bytes += written;
  counters.spilled_bytes += written;
  if (op) {
    op->op.spill_bytes_written += written;
    op->owner.live_spill += written;
    op->owner.peak_spill = std::max(op->owner.peak_spill, op->owner.live_spill);
  }
  counters.peak_spilled_bytes = std::max(counters.peak_spilled_bytes, counters.spilled_bytes);
}

void MemoryLedger::ReleaseSpill(uint64_t bytes, ProfileSlot* op) noexcept {
  std::lock_guard lock(mutex);
  counters.spilled_bytes -= bytes;
  if (op) op->owner.live_spill -= bytes;
}

void MemoryLedger::NotifyRelease() noexcept {
  if (IsForkedChild()) return;
  if (auto listener = observer.lock()) listener->MemoryChanged();
}

MetadataCharge::MetadataCharge(std::shared_ptr<MemoryLedger> ledger, uint64_t bytes)
    : ledger_(std::move(ledger)), bytes_(bytes) {
  if (!ledger_) throw EngineError(ErrorCode::Invalid, "missing memory ledger");
  Add(ledger_->metadata_logical, bytes_);
}

MetadataCharge::~MetadataCharge() { Release(); }

void MetadataCharge::Release() noexcept {
  if (const auto bytes = std::exchange(bytes_, 0)) {
    ledger_->metadata_logical.fetch_sub(bytes, std::memory_order_relaxed);
  }
}

void MetadataCharge::Resize(uint64_t bytes) {
  std::lock_guard lock(ledger_->mutex);
  if (bytes > bytes_) Add(ledger_->metadata_logical, bytes - bytes_);
  else ledger_->metadata_logical.fetch_sub(bytes_ - bytes, std::memory_order_relaxed);
  bytes_ = bytes;
}

ProfileLease::~ProfileLease() {
  if (!ledger_ || !bytes_ || ledger_->IsForkedChild()) return;
  {
    std::lock_guard lock(ledger_->mutex);
    if (working_) ReleaseLocked(*working_, bytes_, false);
    else ledger_->held.fetch_sub(bytes_, std::memory_order_seq_cst);
  }
  if (!working_) ledger_->NotifyRelease();
}

ProfileLease::ProfileLease(const ProfileLease& other) : ledger_(other.ledger_), bytes_(other.bytes_) {
  if (ledger_) {
    {
      std::lock_guard lock(ledger_->mutex);
      auto& stats = ledger_->counters;
      stats.peak_held_bytes = std::max(stats.peak_held_bytes, Add(ledger_->held, bytes_));
    }
    ledger_->MakeRoom(ledger_->working_announced.load(std::memory_order_seq_cst));
  }
}

ProfileLease& ProfileLease::operator=(ProfileLease&& other) noexcept {
  ProfileLease old(std::move(*this));
  ledger_ = std::move(other.ledger_);
  working_ = std::move(other.working_);
  bytes_ = std::exchange(other.bytes_, 0);
  return *this;
}

bool ProfileLease::Reserve(uint64_t bytes) {
  const auto working = working_->Reserve(bytes, true);
  if (!working) return false;
  ledger_->MakeRoom(*working);
  bytes_ += bytes;
  return true;
}

void ProfileLease::ReleaseWorking(uint64_t bytes) {
  std::lock_guard lock(ledger_->mutex);
  ReleaseLocked(*working_, bytes, false);
  bytes_ -= bytes;
}

uint64_t ProfileLease::Available() const {
  std::lock_guard lock(ledger_->mutex);
  BudgetState::Exact exact(*working_);
  return working_->remaining.load(std::memory_order_relaxed);
}

void ProfileLease::Export(uint64_t retained) {
  {
    std::lock_guard lock(ledger_->mutex);
    if (working_) {
      if (retained > bytes_) throw EngineError(ErrorCode::Internal, "profile exceeded snapshot reservation");
      ExportLocked(*working_, retained);
      ReleaseLocked(*working_, bytes_ - retained, false);
    } else {
      // A queued cancellation publishes its prepared plan and query root.
      auto& stats = ledger_->counters;
      const auto held = Add(ledger_->held.load(std::memory_order_relaxed) - bytes_, retained);
      ledger_->held.store(held, std::memory_order_seq_cst);
      stats.peak_held_bytes = std::max(stats.peak_held_bytes, held);
    }
    bytes_ = retained;
  }
  ledger_->MakeRoom(ledger_->working_announced.load(std::memory_order_seq_cst));
  working_.reset();
}

// False in a forked child. It does not have the thread that this one would wait for.
bool BudgetState::WaitForOthers() const noexcept {
  if (ledger->IsForkedChild()) return false;
  std::this_thread::yield();
  return true;
}

uint64_t BudgetState::Used() const noexcept {
  for (;;) {
    const auto changes = grant_changes_.load(std::memory_order_acquire);
    const auto granted = reservation.load(std::memory_order_acquire);
    const auto left = remaining.load(std::memory_order_seq_cst);
    // A claim that overdraws puts its bytes back in the next moment.
    if (left <= granted && !(changes & 1) && grant_changes_.load(std::memory_order_acquire) == changes) return granted - left;
    if (!WaitForOthers()) return 0;
  }
}

// Not less than what is in use, and nothing any more when the query is closed and has given all back. In between it can be
// about twice as much. With many threads the memory in use goes up and down all the time, and this must not follow.
bool BudgetState::AnnouncedFits() const noexcept {
  const bool closed = !active.load(std::memory_order_seq_cst);  // Before `used`, see Announce.
  const auto told = ReadAnnounced().own, used = Used();
  if (closed) return told == used && (used || !registered.load(std::memory_order_relaxed));
  return told >= used && told - used <= used + kSpareSteps * Step(used);
}

// When this returns, what the caller claimed is announced, and stays so while it is held. Whoever claims or releases changes
// `remaining` first and looks at `announced` after that, while this looks at them the other way round. So one of the two
// sees the other, and each thread takes care of its own bytes.
void BudgetState::Announce() noexcept {
  // A forked child has no other queries, and `budgets_mutex_` can be locked for ever there.
  while (!ledger->IsForkedChild() && !AnnouncedFits()) {
    auto version = announcements.load(std::memory_order_seq_cst);
    if ((version & 1) || !announcements.compare_exchange_strong(version, version + 1, std::memory_order_seq_cst)) {
      std::this_thread::yield();
      continue;
    }
    // The others wait until `announcements` is even again. So this must do nothing that can take long.
    // In this order: a claim that succeeds has looked whether the query is open after it took its bytes. So `used` has them.
    const bool closed = !active.load(std::memory_order_seq_cst);
    const auto used = Used();
    const auto target = closed ? used : std::max(used, std::min(reservation.load(std::memory_order_relaxed), used + Step(used)));
    ledger->working_announced.fetch_add(target - announced.load(std::memory_order_relaxed), std::memory_order_seq_cst);
    announced.store(target, std::memory_order_seq_cst);
    announcements.store(version + 2, std::memory_order_seq_cst);
    if (closed && !used && registered.exchange(false, std::memory_order_seq_cst)) ledger->Unregister(this);
    return;
  }
}

// Only two numbers that did not change in between fit together. It is not enough that `announced` is the same again. This
// waits for a change that is under way, because that can have begun before the caller claimed, and then does not contain
// the claim.
BudgetState::Announced BudgetState::ReadAnnounced() const noexcept {
  for (;;) {
    const auto version = announcements.load(std::memory_order_seq_cst);
    const auto own = announced.load(std::memory_order_seq_cst), all = ledger->working_announced.load(std::memory_order_seq_cst);
    if (!(version & 1) && announcements.load(std::memory_order_seq_cst) == version) return {own, all - own};
    if (!WaitForOthers()) return {own, 0};
  }
}

uint64_t BudgetState::ReleaseWorking(uint64_t bytes) noexcept {
  const auto changes = grant_changes_.load(std::memory_order_seq_cst);
  const auto left = remaining.fetch_add(bytes, std::memory_order_seq_cst) + bytes;
  const auto granted = reservation.load(std::memory_order_seq_cst);
  // As in Used(), but without another look at `remaining`, which all threads want, unless the grant changes or a claim
  // fails right now.
  const bool fit = left <= granted && !(changes & 1) && grant_changes_.load(std::memory_order_seq_cst) == changes;
  const auto used = fit ? granted - left : Used();
  const auto told = ReadAnnounced();
  if (told.own - used <= used + kSpareSteps * Step(used) && (used || active.load(std::memory_order_seq_cst)))
    return told.others + used;
  Announce();
  return ReadAnnounced().others + used;
}

BudgetState::Exact::Exact(BudgetState& state) noexcept : state_(state) {
  state_.settling.store(true, std::memory_order_seq_cst);
  while (state_.claiming.load(std::memory_order_seq_cst) != 0) std::this_thread::yield();
}
BudgetState::Exact::~Exact() { state_.settling.store(false, std::memory_order_seq_cst); }

namespace {
constexpr uint64_t kLargestFastClaim = uint64_t{1} << 40;
constexpr uint64_t kLargestBalance = UINT64_MAX - (uint64_t{1} << 57);
}  // namespace

uint64_t BudgetState::Available() noexcept {
  // Fast lock-free read: any in-flight overdraw in Claim() wraps `remaining`
  // above kLargestBalance until the subtraction is undone. Any non-wrapped
  // value is at most the settled remaining balance, so only a wrapped read
  // needs to settle under the ledger mutex.
  const auto free = remaining.load(std::memory_order_acquire);
  if (free <= kLargestBalance) return free;
  std::lock_guard lock(ledger->mutex);
  Exact exact(*this);
  return remaining.load(std::memory_order_acquire);
}

std::optional<uint64_t> BudgetState::Claim(uint64_t bytes, bool optional, uint64_t& usage) {
  if (!active.load(std::memory_order_acquire))
    throw EngineError(ErrorCode::Invalid, "query budget is closed");
  const bool is_awaited = !optional && spare_readings;
  if (is_awaited) asked_while_reading.fetch_add(1, std::memory_order_relaxed);
  // With many threads a compare-and-swap loop on `remaining` retries without
  // bound, because every other claim and release invalidates it. Subtract
  // once instead. A subtraction that overdraws wraps far above any real
  // balance until it is undone, so a claim that reads such a value, or too
  // few bytes, settles under the ledger mutex.
  bool claimed = false;
  const auto used_after = [&](uint64_t before) { return reservation.load(std::memory_order_relaxed) - (before - bytes); };
  if (bytes <= kLargestFastClaim) {
    claiming.fetch_add(1, std::memory_order_seq_cst);
    // Others can take a claim that fails for memory in use, until it has put the bytes back. So one that cannot fit does
    // not begin.
    if (!settling.load(std::memory_order_seq_cst) && bytes <= remaining.load(std::memory_order_relaxed)) {
      const auto before = remaining.fetch_sub(bytes, std::memory_order_seq_cst);
      claimed = bytes <= before && before <= kLargestBalance;
      if (claimed) usage = used_after(before);  // The grant cannot change meanwhile.
      else remaining.fetch_add(bytes, std::memory_order_acq_rel);
    }
    claiming.fetch_sub(1, std::memory_order_seq_cst);
  }
  for (bool last = optional; !claimed;) {
    // Grant changes hold the same mutex, so the public limit can be told
    // apart from an underestimated prepared bound.
    std::unique_lock lock(ledger->mutex);
    std::optional<Exact> exact(std::in_place, *this);
    const auto free = remaining.load(std::memory_order_acquire);
    if (bytes > free) {
      if (optional) return std::nullopt;
      const uint64_t seen = limit;
      const bool beyond_limit = bytes - free > seen - reservation;
      exact.reset();
      lock.unlock();
      if (AskForMore(seen, true)) continue;
      // Another thread can hold the mutex of the spare memory, and wait until this one has read.
      if (is_awaited) throw EngineError(ErrorCode::ResourceLimit, "query working memory limit exceeded while it read spare memory");
      if (!last) {
        last = true;
        std::lock_guard spare_lock(spare_mutex_);
        for (const auto& spare : spare_) spare.give_back(spare.owner);
        continue;
      }
      if (beyond_limit) {
        auto message = "query working memory limit exceeded (limit=" + std::to_string(seen) +
                       " bytes; pass a larger memory_limit or use stream())";
        std::lock_guard reasons_lock(spare_mutex_);
        for (const auto& reason : reasons_)
          if (const auto text = reason.reason(reason.owner, seen); !text.empty()) message += "; " + text;
        throw EngineError(ErrorCode::ResourceLimit, message);
      }
      throw EngineError(ErrorCode::Internal, "prepared plan exceeded its working memory bound");
    }
    usage = used_after(remaining.fetch_sub(bytes, std::memory_order_seq_cst));
    claimed = true;
  }
  if (!active.load(std::memory_order_seq_cst)) {
    ReleaseWorking(bytes);
    throw EngineError(ErrorCode::Invalid, "query budget is closed");
  }
  auto told = ReadAnnounced();
  if (told.own < usage) {
    Announce();
    told = ReadAnnounced();
  }
  // Each thread makes room for the memory of its own query exactly, and for what the others have announced.
  const auto working = told.others + usage;
  RecordPeak(ledger->peak_working, working);
  return working;
}

bool BudgetState::AskForMore(uint64_t seen, bool or_fail) noexcept {
  if (limit.load(std::memory_order_acquire) > seen) return true;  // Another thread has asked meanwhile.
  if (seen >= most) return false;
  // Who got nothing goes to disk, and then asks with every batch.
  constexpr uint32_t kAskAgain = 256;
  if (!or_fail && refused_.load(std::memory_order_relaxed) && refused_.fetch_add(1, std::memory_order_relaxed) % kAskAgain) return false;
  const bool more = TakeStep(seen);
  refused_.store(!more, std::memory_order_relaxed);
  return more;
}

bool BudgetState::TakeStep(uint64_t seen) noexcept {
  if (ledger->IsForkedChild()) return false;
  const auto all = ledger->memory_limit, step = std::min(std::max<uint64_t>(1, all / 16), most - seen);
  // What queries here have reserved and do not use yet is free for the system, but it is still to come. The same goes for other
  // processes, and nobody can see that. By default four queries have 80 % of the machine, so there has to be a quarter for three.
  constexpr uint64_t kOthers = 3;
  const auto available = AvailableMemory();
  if (!available) return false;
  const auto working = ledger->Working();
  std::unique_lock lock(ledger->mutex);
  if (limit.load(std::memory_order_relaxed) > seen) return true;
  const auto held = ledger->held.load(std::memory_order_relaxed), reserved = ledger->counters.active_reserved_bytes;
  if (!active || ledger->waiting.load(std::memory_order_relaxed) || held + reserved + step + all / 4 > all) return false;
  const auto kept = ledger->pages ? ledger->pages->kept() : 0, to_come = reserved - std::min(reserved, working);
  if (*available + kept < to_come + step + kOthers * (all / 4)) {
    // If not even what is still to come would fit, others need what is only kept for later queries.
    lock.unlock();
    if (kept && *available < to_come) ledger->pages->MakeRoom(UINT64_MAX);
    return false;
  }
  Exact exact(*this);
  if (reservation.load(std::memory_order_relaxed) < seen) return false;  // It has shown that it needs less than its limit.
  grant_changes_.fetch_add(1, std::memory_order_seq_cst);
  reservation.fetch_add(step, std::memory_order_seq_cst);
  remaining.fetch_add(step, std::memory_order_seq_cst);
  grant_changes_.fetch_add(1, std::memory_order_seq_cst);
  auto& counters = ledger->counters;
  counters.active_reserved_bytes += step;
  counters.peak_reserved_bytes = std::max(counters.peak_reserved_bytes, counters.active_reserved_bytes);
  limit.fetch_add(step, std::memory_order_release);
  Grew();
  return true;
}

void BudgetState::AddSpare(void* owner, void (*give_back)(void* owner) noexcept) {
  std::lock_guard lock(spare_mutex_);
  spare_.push_back({owner, give_back});
}
void BudgetState::RemoveSpare(void* owner) noexcept {
  std::lock_guard lock(spare_mutex_);
  std::erase_if(spare_, [&](const Spare& spare) { return spare.owner == owner; });
}

void BudgetState::AddReason(const void* owner, std::string (*reason)(const void* owner, uint64_t limit)) {
  std::lock_guard lock(spare_mutex_);
  reasons_.push_back({owner, reason});
}
void BudgetState::RemoveReason(const void* owner) noexcept {
  std::lock_guard lock(spare_mutex_);
  std::erase_if(reasons_, [&](const Reason& reason) { return reason.owner == owner; });
}

std::optional<uint64_t> BudgetState::Reserve(uint64_t bytes, bool optional) {
  uint64_t usage;
  return Claim(bytes, optional, usage);
}

namespace {
struct ProfiledBudgetState final : BudgetState {
  ProfiledBudgetState(std::shared_ptr<MemoryLedger> ledger, uint64_t limit, uint64_t grant, uint64_t most, QueryProfiler& profile)
      : BudgetState(std::move(ledger), limit, grant, most), profile(profile) {
    metadata.Resize(sizeof(ProfiledBudgetState));
  }
  std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
    uint64_t usage;
    const auto working = Claim(bytes, optional, usage);
    if (!working) return working;
    auto peak = std::atomic_ref(profile.peak_working);
    RecordPeak(peak, usage);
    if (auto* op = ProfileScope::Current(); op && &op->owner == &profile) {
      auto op_peak = std::atomic_ref(op->op.peak_working_bytes);
      RecordPeak(op_peak, usage);
    }
    return working;
  }
  void Grew() noexcept override { profile.Grew(limit); }
  QueryProfiler& profile;
};
}  // namespace

BudgetState::BudgetState(std::shared_ptr<MemoryLedger> ledger, uint64_t limit, uint64_t reservation, uint64_t most)
    : ledger(std::move(ledger)), limit(limit), most(most), remaining(reservation), reservation(reservation),
      metadata(this->ledger, sizeof(BudgetState)) {
  this->ledger->Register(this);
}
BudgetState::~BudgetState() { if (registered && !ledger->IsForkedChild()) ledger->Unregister(this); }

QueryBudget::QueryBudget(std::shared_ptr<MemoryLedger> ledger, uint64_t limit,
    std::optional<uint64_t> reservation, QueryProfiler* profiler, uint64_t most, bool if_it_fits) {
  const auto grant = reservation.value_or(limit);
  if (!ledger || limit == 0 || grant == 0 || grant > limit) {
    throw EngineError(ErrorCode::Invalid, "query budget and ledger must be valid");
  }
  if (profiler) {
    state_ = std::make_shared<ProfiledBudgetState>(std::move(ledger), limit, grant, most, *profiler);
    profiler->peak_reserved = grant;
  } else state_ = std::make_shared<BudgetState>(std::move(ledger), limit, grant, most);
  std::lock_guard lock(state_->ledger->mutex);
  auto& counters = state_->ledger->counters;
  if (if_it_fits && Add(state_->ledger->held.load(std::memory_order_relaxed), Add(counters.active_reserved_bytes, grant)) > state_->ledger->memory_limit) {
    state_->active = false;
    return;
  }
  counters.active_reserved_bytes = Add(counters.active_reserved_bytes, grant);
  counters.peak_reserved_bytes = std::max(counters.peak_reserved_bytes, counters.active_reserved_bytes);
}

QueryBudget::~QueryBudget() { Close(); }

bool QueryBudget::RestrictRemaining(uint64_t additional_bytes) {
  std::lock_guard lock(state_->ledger->mutex);
  if (!state_->active) return false;
  BudgetState::Exact exact(*state_);
  // Only releases change the balance now, and they only raise it.
  auto unused = state_->remaining.load(std::memory_order_relaxed);
  if (additional_bytes >= unused) return false;
  state_->grant_changes_.fetch_add(1, std::memory_order_seq_cst);
  while (!state_->remaining.compare_exchange_weak(unused, additional_bytes, std::memory_order_seq_cst)) {}
  state_->reservation.fetch_sub(unused - additional_bytes, std::memory_order_seq_cst);
  state_->grant_changes_.fetch_add(1, std::memory_order_seq_cst);
  state_->ledger->counters.active_reserved_bytes -= unused - additional_bytes;
  return true;
}

void QueryBudget::Close() noexcept {
  if (state_->ledger->IsForkedChild()) return;
  {
    std::lock_guard lock(state_->ledger->mutex);
    if (!state_->active) return;
    state_->ledger->counters.active_reserved_bytes -= state_->reservation;
    state_->active = false;
  }
  state_->Announce();
}

std::shared_ptr<std::pmr::memory_resource> NewDeleteResource() noexcept {
  // It never dies, so nobody counts.
  return {std::shared_ptr<void>{}, std::pmr::new_delete_resource()};
}

std::size_t CheckedSize(std::size_t count, std::size_t width) {
  if (width != 0 && count > std::numeric_limits<std::size_t>::max() / width) {
    throw EngineError(ErrorCode::ResourceLimit, "allocation size overflow");
  }
  return count * width;
}

namespace {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
// Empty if the file cannot be read, as in some containers.
std::string_view ReadSystemFile(const char* name, std::span<char> text) noexcept {
  const int file = ::open(name, O_RDONLY | O_CLOEXEC);
  if (file < 0) return {};
  const auto size = ::read(file, text.data(), text.size());
  ::close(file);
  return {text.data(), static_cast<std::size_t>(std::max<ssize_t>(size, 0))};
}

// The bytes in free blocks of at least 2 MiB on the caller's NUMA node, plus the node id.
std::optional<std::pair<uint64_t, unsigned>> FreeLargeBlocksWithNode() noexcept {
  char text[16 << 10];
  const auto buddyinfo = ReadSystemFile("/proc/buddyinfo", text);
  // Threads of other nodes may touch the memory too. This node then keeps more than its share free.
  unsigned cpu = 0, node = 0;
  (void)::syscall(SYS_getcpu, &cpu, &node, nullptr);
  if (const auto bytes = FreeInLargeBlocks(buddyinfo, node)) return std::pair{*bytes, node};
  return {};
}

std::optional<uint64_t> FreeLargeBlocks() noexcept {
  if (const auto found = FreeLargeBlocksWithNode()) return found->first;
  return {};
}

// High watermark (bytes) of `Node <node>, zone Normal`, streamed line-by-line from /proc/zoneinfo
// (which can exceed 64 KiB on high-core-count hosts due to per-CPU pagesets). Cached per node.
uint64_t ZoneNormalHighWatermarkCached(unsigned node) noexcept {
  constexpr unsigned kCachedNodes = 16;
  static constinit std::array<std::atomic<uint64_t>, kCachedNodes> cache{};
  constexpr uint64_t kPresent = uint64_t{1} << 63;
  if (node < kCachedNodes) {
    const auto v = cache[node].load(std::memory_order_relaxed);
    if (v & kPresent) return v & ~kPresent;
  }
  uint64_t found = 0;
  const int file = ::open("/proc/zoneinfo", O_RDONLY | O_CLOEXEC);
  if (file >= 0) {
    char buf[4096];
    char line[256];
    std::size_t line_len = 0;
    ZoneNormalHighParser parser(node, 4096ULL);
    bool done = false;
    while (!done) {
      const auto n = ::read(file, buf, sizeof(buf));
      if (n <= 0) break;
      for (ssize_t i = 0; i < n && !done; ++i) {
        if (buf[i] == '\n') {
          done = parser.FeedLine({line, line_len});
          line_len = 0;
        } else if (line_len < sizeof(line)) {
          line[line_len++] = buf[i];
        }
      }
    }
    if (!done && line_len) (void)parser.FeedLine({line, line_len});
    ::close(file);
    found = parser.result().value_or(0);
  }
  if (node < kCachedNodes) cache[node].store(kPresent | found, std::memory_order_relaxed);
  return found;
}

uintptr_t NextLargePage(const void* data) noexcept {
  return (reinterpret_cast<uintptr_t>(data) + kLargePage - 1) & ~(kLargePage - 1);
}

bool SystemGivesLargePagesOnRequest() noexcept {
  // Two threads may both ask the system at first. See MadeOnce() for why none waits for the other.
  static constinit std::atomic<int> known{-1};
  if (const int on_request = known.load(std::memory_order_relaxed); on_request >= 0) return on_request;
  bool on_request = ::sysconf(_SC_PAGESIZE) == 4096;
  if (on_request) {
    char pmd_text[32];
    const auto pmd = ReadSystemFile("/sys/kernel/mm/transparent_hugepage/hpage_pmd_size", pmd_text);
    if (!pmd.empty()) {
      uint64_t pmd_bytes = 0;
      const auto* end = pmd.data() + pmd.size();
      while (end > pmd.data() && (end[-1] == '\n' || end[-1] == '\r' || end[-1] == ' ')) --end;
      const auto [parsed, err] = std::from_chars(pmd.data(), end, pmd_bytes);
      if (err != std::errc{} || parsed != end || pmd_bytes != kLargePage) on_request = false;
    }
  }
  if (on_request) {
    char text[64];
    const auto enabled = ReadSystemFile("/sys/kernel/mm/transparent_hugepage/enabled", text);
    on_request = enabled.empty() || LargePagesOnRequest(enabled);
  }
  known.store(on_request, std::memory_order_relaxed);
  return on_request;
}
#endif

// Large working arrays can fault once per 2 MiB instead of once per 4 KiB.
// Leave smaller allocations alone. Rounding both ends inward excludes at
// most two pages and keeps the hint inside the charged capacity. If there are too few
// free blocks of 2 MiB, only the first part of the array gets the hint. If the system does
// not say how many there are, all of it does.
void PreferLargePages([[maybe_unused]] void* ptr, [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  if (bytes < kLargePagesFrom || !SystemGivesLargePagesOnRequest()) return;
  const auto first = NextLargePage(ptr), last = (reinterpret_cast<uintptr_t>(ptr) + bytes) & ~(kLargePage - 1);
  const int saved_errno = errno;
  if (const auto length = large_page_account.Take(ptr, last - first, FreeLargeBlocks().value_or(UINT64_MAX), UntouchedBytes))
    (void)madvise(reinterpret_cast<void*>(first), length, MADV_HUGEPAGE);
  errno = saved_errno;
#endif
}

// Linux keeps the hint with the addresses, also after their pages have gone back. The next block there
// may come when no large pages are free. So a block takes its hint back when it is freed, before another
// one can get its addresses. The large pages that it has stay. There is one call for each block that
// asked: the system has a limit for the number of address ranges that differ in this, and every small
// piece that goes back between blocks in use would be one more.
void ForgetLargePages([[maybe_unused]] void* ptr) noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  const auto length = large_page_account.GiveBack(ptr);
  if (!length) return;
  const int saved_errno = errno;
  // No call only takes the hint back. This one forbids large pages, which is the same where the system
  // gives them on request only. The engine asks nowhere else.
  (void)madvise(reinterpret_cast<void*>(NextLargePage(ptr)), length, MADV_NOHUGEPAGE);
  errno = saved_errno;
#endif
}

// Before the C++ allocator gets a request for a small block. glibc enlarges the heap of a thread only by the block
// that does not fit any more, and each such step stops all other threads that touch new memory at that moment.
// A grouping can ask for 1 GB in small blocks, and with 192 threads the first one of a process spent more than half
// of its time in these steps. A larger block that goes back at once enlarges the heap for many blocks in one step.
// Nobody writes to it, so its pages take no memory before blocks use them, and the budget counts those blocks. The
// setting for larger heaps, M_TOP_PAD, is not for a library to change: it holds for the whole process.
void EnlargeHeapInLargeSteps([[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__GLIBC__)
  constexpr std::size_t kStep = std::size_t{1} << 20;
  thread_local constinit std::size_t left = 0;  // Of the last step, if no request found a freed block.
  if (bytes <= left) {
    left -= bytes;
    return;
  }
  void* volatile block = std::malloc(kStep);  // The compiler may drop the pair without volatile.
  std::free(block);
  left = kStep / 2;  // Blocks that no budget counts come from the same heap.
#endif
}

// The query's budget has granted the bytes, which took the runtime to `working` bytes. Kept
// memory then makes room. That is also necessary for a block that comes from kept memory: another thread may
// be making room at this moment and take what this one has used for what went back.
void* AllocateClaimed(MemoryLedger& ledger, uint64_t working, std::pmr::memory_resource& upstream,
                      std::size_t bytes, std::size_t alignment, bool array) {
  const bool plain = &upstream == std::pmr::new_delete_resource();
  auto* const pages = ledger.pages.get();
  if (pages && plain && PageHeap::Serves(bytes, alignment)) {
    const auto block = pages->Allocate(bytes);
    if (block.data) {
      ledger.MakeRoom(working);
      if (block.fresh && array && !pages->UsesShardLargePages()) PreferLargePages(block.data, bytes);
      return block.data;
    }
  }
  ledger.MakeRoom(working);
  // The page heap has raised the limits beyond which glibc would map this step on its own and return it.
  if (pages && plain && !PageHeap::Serves(bytes, alignment)) EnlargeHeapInLargeSteps(bytes);
  auto* ptr = upstream.allocate(bytes, alignment);
  if (array && plain) PreferLargePages(ptr, bytes);
  return ptr;
}

// Before the ledger releases the bytes. Returns whether they are kept now. After the release
// the caller then calls MakeRoom.
bool FreeClaimed(MemoryLedger& ledger, std::pmr::memory_resource& upstream, void* ptr,
                 std::size_t bytes, std::size_t alignment) noexcept {
  auto* const pages = ledger.pages.get();
  const bool kept = pages && pages->Owns(ptr);
  if (bytes >= kLargePagesFrom && (!kept || !pages->UsesShardLargePages())) ForgetLargePages(ptr);
  if (kept) pages->Free(ptr, bytes);
  else upstream.deallocate(ptr, bytes, alignment);
  return kept;
}
}  // namespace

uint64_t UntouchedBytes([[maybe_unused]] const void* data, [[maybe_unused]] uint64_t bytes) noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  constexpr uint64_t kPlaces = 8;
  const int saved_errno = errno;
  uint64_t untouched = 0;
  for (uint64_t i = 0; i < kPlaces; ++i) {
    // In the middle of each eighth. It fails if another thread has just given the memory back.
    const auto at = (NextLargePage(data) + (2 * i + 1) * (bytes / (2 * kPlaces))) & ~uintptr_t{4095};
    unsigned char resident = 0;
    if (::mincore(reinterpret_cast<void*>(at), 1, &resident) == 0 && !(resident & 1)) ++untouched;
  }
  errno = saved_errno;
  return bytes / kPlaces * untouched;
#else
  return bytes;
#endif
}

bool LargePagesAvailable() noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  return SystemGivesLargePagesOnRequest();
#else
  return false;
#endif
}

uint64_t RequestLargePages([[maybe_unused]] void* aligned, [[maybe_unused]] uint64_t bytes) noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  if (bytes < kLargePage || !SystemGivesLargePagesOnRequest()) return 0;
  const auto free_info = FreeLargeBlocksWithNode();
  if (!free_info) return 0;
  const auto [free, node] = *free_info;
  // Keep a reserve of free 2 MiB+ blocks above the Normal zone's high watermark so MADV_HUGEPAGE
  // faults stay out of Linux synchronous direct compaction when page cache fills most of RAM.
  const uint64_t reserve = std::max<uint64_t>(uint64_t{256} << 20, 2 * ZoneNormalHighWatermarkCached(node));
  const uint64_t usable = free > reserve ? free - reserve : 0;
  if (usable < 2 * kLargePage) return 0;
  const auto length = bytes & ~(kLargePage - 1);
  const int saved_errno = errno;
  const auto taken = large_page_account.Take(aligned, length, usable, UntouchedBytes);
  if (taken && ::madvise(aligned, taken, MADV_HUGEPAGE) != 0) {
    (void)large_page_account.GiveBack(aligned);
    errno = saved_errno;
    return 0;
  }
  errno = saved_errno;
  return taken;
#else
  return 0;
#endif
}

void ReleaseLargePages([[maybe_unused]] void* aligned, [[maybe_unused]] bool unadvise) noexcept {
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
  const auto length = large_page_account.GiveBack(aligned);
  if (!length || !unadvise) return;
  const int saved_errno = errno;
  (void)::madvise(aligned, length, MADV_NOHUGEPAGE);
  errno = saved_errno;
#endif
}

BudgetResource::BudgetResource(const std::shared_ptr<QueryBudget>& budget,
    std::shared_ptr<std::pmr::memory_resource> upstream)
    : state_(State(budget)), upstream_(std::move(upstream)),
      metadata_(Borrow(state_->ledger), sizeof(BudgetResource)) {
  if (!upstream_) throw EngineError(ErrorCode::Invalid, "missing upstream allocator");
}

void* BudgetResource::do_allocate(std::size_t bytes, std::size_t alignment) { return Take(bytes, alignment, false); }

void* BudgetResource::TryAllocate(std::size_t bytes, std::size_t alignment) {
  try {
    return Take(bytes, alignment, true);
  } catch (const std::bad_alloc&) {
    return nullptr;
  } catch (const EngineError&) {  // The query is over.
    return nullptr;
  }
}

void* BudgetResource::Take(std::size_t bytes, std::size_t alignment, bool optional) {
  CheckAlignment(alignment);
  for (;;) {
    allocating_.fetch_add(1, std::memory_order_seq_cst);
    if (!closing_.load(std::memory_order_seq_cst)) break;
    allocating_.fetch_sub(1, std::memory_order_seq_cst);
    // Wait for the Export() to end. It may have failed, and then this call tries again.
    std::lock_guard lock(mutex_);
    if (exported_) throw EngineError(ErrorCode::Invalid, "cannot allocate through an exported resource");
  }
  struct Leave {
    std::atomic<uint32_t>& count;
    ~Leave() { count.fetch_sub(1, std::memory_order_seq_cst); }
  } leave{allocating_};
  const auto working = state_->Reserve(bytes, optional);
  if (!working) return nullptr;
  live_bytes_.fetch_add(bytes, std::memory_order_relaxed);
  try {
    return AllocateClaimed(*state_->ledger, *working, *upstream_, bytes, alignment, true);
  } catch (...) {
    state_->ReleaseWorking(bytes);
    live_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    throw;
  }
}

void BudgetResource::do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) {
  const bool kept = FreeClaimed(*state_->ledger, *upstream_, ptr, bytes, alignment);
  if (state_->ledger->IsForkedChild()) return;
  releasing_.fetch_add(1, std::memory_order_seq_cst);
  if (!closing_.load(std::memory_order_seq_cst)) {
    const auto working = state_->ReleaseWorking(bytes);
    live_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    releasing_.fetch_sub(1, std::memory_order_seq_cst);
    if (kept) state_->ledger->MakeRoom(working);
    return;
  }
  releasing_.fetch_sub(1, std::memory_order_seq_cst);
  bool notify;
  uint64_t working;
  {
    std::lock_guard lock(mutex_);
    if (exported_) {
      std::lock_guard ledger_lock(state_->ledger->mutex);
      state_->ledger->held.fetch_sub(bytes, std::memory_order_seq_cst);
      working = state_->ledger->working_announced.load(std::memory_order_seq_cst);
    } else working = state_->ReleaseWorking(bytes);
    live_bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    notify = exported_;
  }
  if (kept) state_->ledger->MakeRoom(working);
  if (notify) state_->ledger->NotifyRelease();
}

bool BudgetResource::do_is_equal(const std::pmr::memory_resource& other) const noexcept {
  return this == &other;
}

uint64_t BudgetResource::Export() {
  std::lock_guard lock(mutex_);
  if (exported_) return 0;
  closing_.store(true, std::memory_order_seq_cst);
  if (allocating_.load(std::memory_order_seq_cst) != 0) {
    closing_.store(false, std::memory_order_seq_cst);
    throw EngineError(ErrorCode::Invalid, "resource allocation is in progress");
  }
  // A deallocation that began before closing_ was set finishes its count first.
  while (releasing_.load(std::memory_order_seq_cst) != 0) std::this_thread::yield();
  std::lock_guard ledger_lock(state_->ledger->mutex);
  const auto bytes = live_bytes_.load(std::memory_order_relaxed);
  ExportLocked(*state_, bytes);
  exported_ = true;
  return bytes;
}

namespace {
thread_local ReleaseScope* release_scope = nullptr;
}

ReleaseScope::ReleaseScope(std::vector<std::shared_ptr<void>>& kept) noexcept : outer_(std::exchange(release_scope, this)), kept_(kept) {}
// The memory goes after this. So what a release function itself lets go of is not kept here any more.
ReleaseScope::~ReleaseScope() { release_scope = outer_; }
bool ReleaseScope::Empty() noexcept { return !release_scope || release_scope->kept_.empty(); }
void ReleaseScope::Keep(std::shared_ptr<void>& owner) noexcept {
  if (!release_scope) return;
  // How many exceptions were on their way when the code of the application began, or -1 outside of it.
  if (const int before = release_scope->in_application_; before >= 0 && std::uncaught_exceptions() <= before) return;
  try { release_scope->kept_.push_back(std::move(owner)); }
  catch (const std::bad_alloc&) {}  // Then it goes at once.
}

ApplicationCall::ApplicationCall(bool application) noexcept
    : scope_(release_scope),
      outer_(scope_ ? std::exchange(scope_->in_application_, application ? std::uncaught_exceptions() : -1) : -1) {}
ApplicationCall::~ApplicationCall() {
  if (scope_) scope_->in_application_ = outer_;
}

class Allocation {
 public:
  Allocation(std::shared_ptr<BudgetState> state, std::size_t bytes,
      std::size_t alignment, std::shared_ptr<std::pmr::memory_resource> upstream)
      : state_(std::move(state)), ledger_(state_->ledger.get()), upstream_(std::move(upstream)),
        size(bytes), alignment_(alignment) {
    CheckAlignment(alignment);
    if (!upstream_) throw EngineError(ErrorCode::Invalid, "missing upstream allocator");
    const auto working = state_->Reserve(size);
    try {
      if (size != 0) data = static_cast<std::byte*>(AllocateClaimed(*ledger_, *working, *upstream_, size, alignment, false));
    } catch (...) {
      state_->ReleaseWorking(size);
      throw;
    }
  }
  Allocation(std::shared_ptr<MemoryLedger> ledger, std::shared_ptr<void> owner,
             std::span<const std::byte> bytes)
      : foreign_ledger_(std::move(ledger)), ledger_(foreign_ledger_.get()), external_owner_(std::move(owner)),
        origin(external_owner_.get()), data(const_cast<std::byte*>(bytes.data())), size(bytes.size()),
        from_application(external_owner_ != nullptr) {
    if (!ledger_) throw EngineError(ErrorCode::Invalid, "missing memory ledger");
    if (bytes.size() != 0 && (external_owner_.use_count() == 0 || !data)) {
      throw EngineError(ErrorCode::Invalid, "imported bytes need an owner and data");
    }
    std::lock_guard lock(ledger_->mutex);
    auto& imported = ledger_->counters.imported_logical_bytes;
    imported = Add(imported, size);
  }
  ~Allocation() {
    const bool kept = upstream_ && data && FreeClaimed(*ledger_, *upstream_, data, size, alignment_);
    if (ledger_->IsForkedChild()) return;
    uint64_t working;
    if (state_ && !exported_) working = state_->ReleaseWorking(size);
    else {
      std::lock_guard lock(ledger_->mutex);
      if (exported_) ledger_->held.fetch_sub(size, std::memory_order_seq_cst);
      else ledger_->counters.imported_logical_bytes -= size;
      working = ledger_->working_announced.load(std::memory_order_seq_cst);
    }
    if (kept) ledger_->MakeRoom(working);
    if (exported_) ledger_->NotifyRelease();
    if (from_application) ReleaseScope::Keep(external_owner_);
  }
  uint64_t Export() {
    std::lock_guard lock(ledger_->mutex);
    if (!state_ || exported_) return 0;
    ExportLocked(*state_, size);
    exported_ = true;
    return size;
  }
  // Keeps the ledger too. Foreign memory has no budget.
  std::shared_ptr<BudgetState> state_;
  std::shared_ptr<MemoryLedger> foreign_ledger_;
  MemoryLedger* const ledger_;
  std::shared_ptr<std::pmr::memory_resource> upstream_;
  std::shared_ptr<void> external_owner_;
  const void* origin = this;  // Buffer::Storage
  std::byte* data = nullptr;
  std::size_t size;
  bool from_application = false;  // A release function of the application frees it.
  std::size_t alignment_ = 1;
  bool exported_ = false;
};

Buffer::Buffer(std::shared_ptr<Allocation> owner, std::size_t offset, std::size_t length)
    : owner_(std::move(owner)), offset_(offset), length_(length) {}

const std::byte* Buffer::data() const noexcept {
  if (!owner_ || !owner_->data) return nullptr;
  return owner_->data + offset_;
}

std::size_t Buffer::capacity() const noexcept { return owner_ ? owner_->size : 0; }

Buffer::Storage Buffer::storage() const noexcept {
  if (!owner_) return {};
  return {owner_->origin, owner_->data, owner_->size};
}

std::pair<const void*, std::size_t> Buffer::ForeignOwner(const MemoryLedger* target) const noexcept {
  if (!owner_ || owner_->ledger_ == target) return {nullptr, 0};
  return {owner_.get(), owner_->size};
}

bool Buffer::ChargedTo(const QueryBudget& budget) const noexcept {
  return !owner_ || owner_->state_ == budget.state();
}

bool Buffer::ChargedTo(const BudgetResource& resource) const noexcept {
  return !owner_ || owner_->state_ == resource.state_;
}

Buffer Buffer::Slice(std::size_t offset, std::size_t length) const {
  if (offset > length_ || length > length_ - offset) {
    throw EngineError(ErrorCode::Invalid, "buffer slice is out of bounds");
  }
  return Buffer(owner_, offset_ + offset, length);
}

void Buffer::Compact(const std::shared_ptr<QueryBudget>& budget) {
  if (owner_ && owner_->size > length_) {
    *this = length_ ? Copy(budget, {data(), length_}) : Buffer{};
  }
}

uint64_t Buffer::Export() const { return owner_ ? owner_->Export() : 0; }

Buffer Buffer::ImportInto(const std::shared_ptr<MemoryLedger>& ledger,
                         std::pmr::unordered_map<const void*, Buffer>& owners) const {
  if (!owner_ || owner_->ledger_ == ledger.get()) return *this;
  auto it = owners.find(owner_.get());
  if (it == owners.end()) {
    auto imported = Import(ledger, owner_, {owner_->data, owner_->size});
    imported.owner_->origin = owner_->origin;
    // For this ledger, memory that the engine has allocated for another one is foreign too. No release function runs for it.
    imported.owner_->from_application = owner_->from_application;
    it = owners.emplace(owner_.get(), std::move(imported)).first;
  }
  return it->second.Slice(offset_, length_);
}

Buffer Buffer::Copy(const std::shared_ptr<QueryBudget>& budget, std::span<const std::byte> source) {
  auto writable = MutableBuffer::Allocate(budget, source.size());
  if (!source.empty()) std::memcpy(writable.data(), source.data(), source.size());
  return std::move(writable).Freeze();
}

Buffer Buffer::Import(std::shared_ptr<MemoryLedger> ledger, std::shared_ptr<void> owner,
                      std::span<const std::byte> bytes) {
  return Buffer(std::make_shared<Allocation>(std::move(ledger), std::move(owner), bytes),
                0, bytes.size());
}

MutableBuffer::MutableBuffer(std::shared_ptr<Allocation> owner) : owner_(std::move(owner)) {}

MutableBuffer MutableBuffer::Allocate(const std::shared_ptr<QueryBudget>& budget,
    std::size_t bytes, std::size_t alignment, std::shared_ptr<std::pmr::memory_resource> upstream) {
  return MutableBuffer(std::make_shared<Allocation>(State(budget), bytes, alignment, std::move(upstream)));
}

MutableBuffer MutableBuffer::TryReuse(const std::shared_ptr<QueryBudget>& budget,
    Buffer& buffer, std::size_t min_bytes) {
  if (!budget || !buffer.owner_ || buffer.owner_.use_count() != 1 ||
      buffer.owner_->state_ != budget->state() || buffer.owner_->size < min_bytes) return {};
  {
    std::lock_guard lock(buffer.owner_->ledger_->mutex);
    if (buffer.owner_->exported_ || !buffer.owner_->state_->active) return {};
  }
  MutableBuffer result(std::move(buffer.owner_));
  buffer = {};
  return result;
}

std::byte* MutableBuffer::data() noexcept { return owner_ ? owner_->data : nullptr; }
std::size_t MutableBuffer::size() const noexcept { return owner_ ? owner_->size : 0; }

Buffer MutableBuffer::Freeze() && {
  auto length = size();
  return Buffer(std::move(owner_), 0, length);
}

}  // namespace quixote::detail
