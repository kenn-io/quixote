// SPDX-License-Identifier: MIT
#include "join_range.h"
#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <cmath>
#include <cstring>
#include <numeric>
#include <thread>
#include "join.h"
#include "stack_guard.h"
#include "timeseries/series_index.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
using Term = RangeTerms::Term;

bool HasOrderedNumbers(const Type& type) {
  return type.integer_bits() || type.is_floating() || type.is_date() || type.has_unit() ||
         type.id() == TypeId::Decimal128;
}

// Decimals of one scale have the same integers, whatever their precision is.
bool HaveOneOrder(const Type& a, const Type& b) {
  return HasOrderedNumbers(a) && (a == b || (a.id() == TypeId::Decimal128 && b.id() == TypeId::Decimal128 && a.scale() == b.scale()));
}

// A comparison of a value of the build side with one of the probe side.
struct Comparison {
  Term build;
  RangeTerms::Bound probe;
  bool upper;  // whether `probe` is an upper bound of `build`
  size_t term;
  unsigned half;  // of a BETWEEN or an abs(): 1 for its lower bound and 2 for the upper one
};

// The expression without casts that leave its number as it is. A timestamp and the integer with its ticks have the same.
const Term& WithoutSameNumbers(const Term& e) {
  CheckStack();
  if (e->op != Op::Cast) return e;
  const auto &from = e->left->type, &to = e->type;
  const auto has_ticks = [](const Type& type) { return type.has_unit() && ValueBitWidth(type) == 64; };
  const bool wider = from.integer_bits() && to.integer_bits() && !to.is_unsigned_integer() &&
                     from.integer_bits() + from.is_unsigned_integer() <= to.integer_bits();
  return wider || (from == Type::Int64 && has_ticks(to)) || (has_ticks(from) && to == Type::Int64) ? WithoutSameNumbers(e->left) : e;
}

// The same for what is compared with a distance. A floating-point number of 32 bits is the same one with 64.
const Term& WithoutSameDistance(const Term& e) {
  const auto& number = WithoutSameNumbers(e);
  return number->op == Op::Cast && number->type == Type::Float64 && number->left->type == Type::Float32 ? number->left : number;
}

// Whether it is the left number minus the right one.
bool IsDifference(const BoundExpr& e) {
  return (e.op == Op::Subtract && ((e.type.integer_bits() && !e.type.is_unsigned_integer()) || e.type.is_floating())) ||
         (e.op == Op::DateDiffDays && e.left->type == Type::Date32 && e.right->type == Type::Date32);
}

// A number as an integer in the same order. A NaN is greater than all numbers.
template <class T, class Bits = std::conditional_t<sizeof(T) == 8, int64_t, int32_t>>
int64_t OrderOf(T value) {
  const int64_t bits = std::bit_cast<Bits>(value + T{0});  // -0.0 becomes 0.0.
  constexpr int64_t most = std::numeric_limits<Bits>::max();
  return value != value ? most : bits < 0 ? bits ^ most : bits;
}

// The values as integers in the same order, also as neighbors if no value lies between them. A NaN is greater than all numbers.
// Fails if a decimal needs more than 64 bits.
void ReadOrdered(Type type, const Column& column, uint64_t begin, std::span<int64_t> out) {
  const auto* values = column.values.data();
  const auto first = column.offset + begin;
  const auto real = [&]<class T>() {
    for (size_t i = 0; i < out.size(); ++i) {
      T value;
      std::memcpy(&value, values + (first + i) * sizeof(T), sizeof(T));
      out[i] = OrderOf(value);
    }
  };
  if (type == Type::Float64) return real.template operator()<double>();
  if (type == Type::Float32) return real.template operator()<float>();
  if (type.id() != TypeId::Decimal128) return ReadTimes(type, column, begin, out);
  for (size_t i = 0; i < out.size(); ++i) {
    Int128 value;
    std::memcpy(&value, values + (first + i) * sizeof(value), sizeof(value));
    out[i] = static_cast<int64_t>(value);
    if (out[i] != value && (column.validity.size() == 0 || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), first + i)))
      throw EngineError(ErrorCode::NotImplemented, "a range of large decimals");
  }
}

template <class Visit>
void VisitNulls(const Column& column, size_t count, const Visit& visit) {
  if (!column.validity.size()) return;
  const auto* bits = reinterpret_cast<const uint8_t*>(column.validity.data());
  for (size_t i = 0; i < count; ++i) if (!bits::GetBit(bits, column.offset + i)) visit(i);
}

void AddValue(BoundPlan& plan, const Term& value) {
  plan.values.push_back(value);
  plan.schema.fields.push_back({"", value->type, true, {}});
}

// The first of `times` from `begin` to `end`, which ascend, that is not less than `time`.
uint32_t FirstFrom(const int64_t* times, uint32_t begin, uint32_t end, int64_t time) {
  auto count = end - begin;
  while (count > 0) {
    const auto half = count / 2;
    const bool less = times[begin + half] < time;
    begin = less ? begin + half + 1 : begin;
    count = less ? count - half - 1 : half;
  }
  return begin;
}
}  // namespace

std::optional<RangeTerms> RangeTerms::Find(const JoinPlan& plan) {
  if (!plan.filter || plan.asof || RangeLimits().off.load(std::memory_order_relaxed)) return {};
  const auto left = plan.left.plan->schema.fields.size();
  std::vector<Term> terms;
  std::vector<unsigned> halves;  // that each of them has
  std::vector<Comparison> comparisons;
  // Which sides an expression reads.
  const auto reads = [&](const BoundExpr& e) {
    std::pair<bool, bool> sides;
    VisitColumnRefs(e, [&](size_t column) { (column < left ? sides.first : sides.second) = true; });
    return sides;
  };
  // Of a difference between both sides that is compared with something from the probe side: the build value and what it has to be at most
  // or at least. p - b <= c is b >= p - c, and b - p <= c is b <= p + c.
  const auto compare_difference = [&](const Term& distance, const Term& with, bool is_less, bool inclusive, unsigned half) {
    const auto& e = WithoutSameDistance(distance);
    if (!IsDifference(*e)) return false;
    // A NaN is greater than all numbers. So with one of them a difference can be at least as large as anything.
    if (e->type.is_floating() && !is_less) return false;
    const auto &x = WithoutSameNumbers(e->left), &y = WithoutSameNumbers(e->right);
    const auto a = reads(*x), b = reads(*y);
    const bool minus = b.second && !b.first && !a.second;
    if (!minus && !(a.second && !a.first && !b.second)) return false;
    comparisons.push_back({minus ? y : x, {minus ? x : y, inclusive, with, minus, static_cast<int>(e->type.integer_bits())}, is_less != minus, terms.size(), half});
    return true;
  };
  // `part` is the half of a BETWEEN, or 0. Returns how many halves the comparison has otherwise.
  const auto compare = [&](const Term& a, const Term& b, bool inclusive, unsigned part = 0) -> unsigned {
    if (!HaveOneOrder(a->type, b->type)) return 1;
    const auto &less = WithoutSameNumbers(a), &greater = WithoutSameNumbers(b);
    const auto of_less = reads(*less), of_greater = reads(*greater);
    const auto half = std::max(part, 1u);
    if (of_less.second && !of_less.first && !of_greater.second) comparisons.push_back({less, {greater, inclusive}, true, terms.size(), half});
    else if (of_greater.second && !of_greater.first && !of_less.second) comparisons.push_back({greater, {less, inclusive}, false, terms.size(), half});
    else if (of_less.second && of_greater.second) return 1;
    else if (of_greater.second) compare_difference(greater, less, false, inclusive, half);
    else if (of_less.second && !compare_difference(less, greater, true, inclusive, half) && !part) {
      // abs(p - b) <= c is b >= p - c and b <= p + c.
      const auto& size = WithoutSameDistance(less);
      if (size->op != Op::Abs || !compare_difference(size->left, greater, true, inclusive, 1)) return 1;
      auto other = comparisons.back();
      other.upper = !other.upper, other.probe.minus = !other.probe.minus, other.half = 2;
      comparisons.push_back(std::move(other));
      return 2;
    }
    return 1;
  };
  const auto split = [&](const auto& self, const Term& e) -> void {
    CheckStack();
    if (e->op == Op::And) {
      self(self, e->left);
      self(self, e->right);
      return;
    }
    unsigned count = 1;
    if (e->op == Op::Less || e->op == Op::LessEqual) count = compare(e->left, e->right, e->op == Op::LessEqual);
    if (e->op == Op::Between && !e->value) {  // not SYMMETRIC
      count = 2;
      compare(e->right, e->left, true, 1);
      compare(e->left, e->otherwise, true, 2);
    }
    terms.push_back(e);
    halves.push_back(count);
  };
  for (const auto& predicate : plan.filter->predicates) split(split, predicate);
  if (comparisons.empty()) return {};

  // Two ends of one value are best. After that a begin and an end of the build rows: first those that one value of the probe
  // side is compared with, then those of one type, since another pair hardly belongs together. Then one end.
  const Comparison *key = nullptr, *end = nullptr;
  int best = 0;
  for (const auto& a : comparisons) {
    if (!best) key = &a, best = 1;
    for (const auto& b : comparisons) {
      if (!a.upper || b.upper) continue;
      const bool one = BoundExprEqual(a.build, b.build);
      if (!one && halves[b.term] == 2 && terms[b.term]->op != Op::Between) continue;  // An abs() settles both ends of its value or none.
      const int rank = one ? 4 : BoundExprEqual(a.probe.value, b.probe.value) ? 3 : a.build->type == b.build->type ? 2 : 0;
      if (rank > best) key = &a, end = rank == 4 ? nullptr : &b, best = rank;
    }
  }
  RangeTerms out;
  out.key = key->build;
  // Which halves the search uses, and which of them need no test after that.
  std::vector<unsigned> used(terms.size()), settled(terms.size());
  const auto use = [&](const Comparison& c) {
    used[c.term] |= c.half;
    if (c.probe.is_exact()) settled[c.term] |= c.half;
  };
  for (const auto& c : comparisons) {
    if (!BoundExprEqual(c.build, out.key)) continue;
    (c.upper ? out.upper : out.lower).push_back(c.probe);
    use(c);
  }
  if (end) {
    out.end = end->build;
    out.reach = end->probe;
    out.end_term = terms[end->term];
    use(*end);
  }
  // A search leaves out pairs that would be tested one by one. An error in another condition does not count for these, since an AND
  // is false as soon as one part is. But a BETWEEN with an error in one half fails also if the other half is false. And a semi join
  // leaves a row at its first match, which is another one in an order. So there it would depend on the time of the order whether
  // the query fails. An integer that overflows does not count for that: it is an error only if the query needs it, and after a match
  // no other pair of the row is needed. The bounds of the range are no such case either: the search needs them, and does not begin if
  // one cannot be computed.
  const bool stops_early = plan.type == JoinType::LeftSemi || plan.type == JoinType::LeftAnti;
  for (size_t i = 0; i < terms.size(); ++i) {
    const auto& term = *terms[i];
    const unsigned all = halves[i] == 2 ? 3 : 1;
    if (settled[i] == all) continue;
    if (used[i] && used[i] != all ? CanFailOnAnyRow(used[i] == 1 ? *term.otherwise : *term.right) : stops_early && CanFailOnAnyRow(term, Overflow::MayHide)) return {};
    out.rest.push_back(terms[i]);
  }
  return out;
}

RangeSearch::RangeSearch(const JoinPlan& plan, RangeTerms terms, std::shared_ptr<BudgetResource> resource,
                         std::shared_ptr<QueryBudget> budget, size_t contexts)
    : terms_(std::move(terms)), resource_(std::move(resource)), budget_(std::move(budget)), readers_(contexts) {
  const auto left = plan.left.plan->schema.fields.size();
  const auto add = [&](const RangeTerms::Bound& bound) {
    AddValue(bounds_, bound.value);
    if (bound.shift) AddValue(bounds_, bound.shift), has_differences_ = true;
  };
  for (const auto* side : {&terms_.lower, &terms_.upper}) for (const auto& bound : *side) add(bound);
  if (terms_.reach) add(*terms_.reach);
  AddValue(pair_key_, terms_.key);
  const auto of_build = [&](const Term& e) { return RemapColumns(e, [&](size_t column) { return column - left; }); };
  AddValue(build_values_, of_build(terms_.key));
  if (terms_.end) AddValue(build_values_, of_build(terms_.end));
  rest_.schema = rest_with_end_.schema = plan.filter->schema;
  rest_.predicates = rest_with_end_.predicates = terms_.rest;
  if (terms_.end_term) rest_with_end_.predicates.push_back(terms_.end_term);
}

RangeSearch::~RangeSearch() {
  if (registered_) budget_->state()->RemoveSpare(this);
  Free();
}

bool RangeSearch::Bind(size_t context, const Batch& probe, uint64_t begin, uint32_t count) noexcept {
  try {
    const auto values = Compute(bounds_, Columns(probe), begin, count);
    const auto reading = Read(context);
    if (!reading) return false;
    if (!reading.reader_->bounds) {
      auto* const memory = resource_->TryAllocate(sizeof(Bounds), 64);
      if (!memory) return false;
      reading.reader_->bounds = new (memory) Bounds;
    }
    auto& bounds = *reading.reader_->bounds;
    std::fill_n(bounds.low.begin(), count, INT64_MIN);
    std::fill_n(bounds.high.begin(), count, INT64_MAX);
    std::fill_n(bounds.reach.begin(), count, INT64_MIN);
    std::array<int64_t, kBlock> bound, shift;
    size_t at = 0;
    const auto read = [&](std::array<int64_t, kBlock>& into) -> const Column& {
      const auto& column = Columns(values)[at];
      ReadOrdered(bounds_.schema.fields[at++].type, column, 0, std::span(into).first(count));
      return column;
    };
    bool overflows = false;
    // `of_end` says that the bound is for the end of the build rows and not for their key.
    const auto next = [&](const RangeTerms::Bound& term, bool upper, bool of_end, std::array<int64_t, kBlock>& out) {
      const bool inclusive = term.inclusive;
      const auto& column = read(bound);
      const auto nothing = [&](size_t i) { bounds.low[i] = INT64_MAX, bounds.high[i] = INT64_MIN; };
      if (term.shift && !term.is_exact()) {
        const auto& by = Columns(values)[at];
        const auto number = [&](const Column& from, size_t field, size_t i) -> double {
          const auto get = [&]<class T>(T value) {
            std::memcpy(&value, from.values.data() + (from.offset + i) * sizeof(T), sizeof(T));
            return value;
          };
          return bounds_.schema.fields[field].type == Type::Float32 ? get(0.0F) : get(0.0);
        };
        // The build value has the type of the probe value.
        const bool single = bounds_.schema.fields[at - 1].type == Type::Float32;
        constexpr double most = std::numeric_limits<float>::max();
        for (uint32_t i = 0; i < count; ++i) {
          const auto value = number(column, at - 1, i), add = number(by, at, i);
          if (!std::isfinite(value) || !std::isfinite(add)) continue;  // The pairs tell.
          // The difference of the pair is rounded, and so is this sum. Both errors are less than the last bits of the two numbers.
          const double sum = term.minus ? value - add : value + add, more = std::scalbn(std::abs(value) + std::abs(add), single ? -21 : -50);
          const double wide = upper ? sum + more : sum - more, end = upper ? HUGE_VAL : -HUGE_VAL;
          if (wide != wide) continue;
          const auto order = single ? OrderOf(std::nextafter(static_cast<float>(std::clamp(wide, -most, most)), static_cast<float>(end)))
                                    : OrderOf(std::nextafter(wide, end));
          out[i] = upper ? std::min(out[i], order) : std::max(out[i], order);
        }
        ++at;
        VisitNulls(column, count, nothing);
        VisitNulls(by, count, nothing);
        return;
      }
      if (term.shift) {
        const auto& by = read(shift);
        const auto [least, most] = extremes_[of_end];
        const auto too_large = Int128{1} << (term.bits - 1);
        std::bitset<kBlock> missing;
        VisitNulls(column, count, [&](size_t i) { missing.set(i); });
        for (uint32_t i = 0; i < count; ++i) {
          if (missing[i] || least > most) continue;
          // If the difference to any build row is too large, it can be an error. So the join computes all of them.
          overflows |= Int128{bound[i]} - least >= too_large || Int128{most} - bound[i] >= too_large;
          const auto value = Int128{bound[i]} + (term.minus ? -Int128{shift[i]} : Int128{shift[i]}) + (inclusive ? 0 : upper ? -1 : 1);
          if (upper ? value < INT64_MIN : value > INT64_MAX) nothing(i);
          else if (upper) out[i] = static_cast<int64_t>(std::min<Int128>(out[i], value));
          else out[i] = static_cast<int64_t>(std::max<Int128>(out[i], value));
        }
        VisitNulls(column, count, nothing);
        VisitNulls(by, count, nothing);
        return;
      }
      for (uint32_t i = 0; i < count; ++i) {
        if (upper) {
          if (!inclusive && bound[i] == INT64_MIN) nothing(i);
          else out[i] = std::min(out[i], bound[i] - !inclusive);
        } else {
          if (!inclusive && bound[i] == INT64_MAX) nothing(i);
          else out[i] = std::max(out[i], bound[i] + !inclusive);
        }
      }
      VisitNulls(column, count, nothing);
    };
    for (const auto& b : terms_.lower) next(b, false, false, bounds.low);
    for (const auto& b : terms_.upper) next(b, true, false, bounds.high);
    if (terms_.reach) next(*terms_.reach, false, true, bounds.reach);
    return !overflows;
  } catch (...) {
    // A bound that is an error counts only if a pair needs it, and the search is no reason to fail for memory. So the join tests
    // the rows one by one and finds out. It does that with bounds that need more than 64 bits, too.
    return false;
  }
}

RangeSearchLimits& RangeLimits() {
  static RangeSearchLimits limits;
  return limits;
}

RangeSearch::Reading RangeSearch::Read(size_t context) noexcept {
  if (RangeLimits().readings.load(std::memory_order_relaxed) && RangeLimits().readings.fetch_sub(1, std::memory_order_relaxed) == 1) GiveBack();
  auto& reader = readers_[context];
  reader.reads.store(true, std::memory_order_seq_cst);
  Reading reading(&reader);
  ++spare_readings;
  if (gone_.load(std::memory_order_seq_cst)) return {};
  return reading;
}

// Called by any thread that needs memory, see BudgetState::AddSpare. Those that read do not allocate meanwhile, so they never
// wait for this one.
void RangeSearch::GiveBack() noexcept {
  if (!gone_.exchange(true, std::memory_order_seq_cst)) {
    off_.store(true, std::memory_order_relaxed);
    for (auto& reader : readers_) while (reader.reads.load(std::memory_order_seq_cst)) std::this_thread::yield();
    Free();
    freed_.store(true, std::memory_order_release);
  }
  while (!freed_.load(std::memory_order_acquire)) std::this_thread::yield();
}

void RangeSearch::Free() noexcept {
  if (block_) resource_->deallocate(std::exchange(block_, nullptr), block_bytes_, 64);
  for (auto& reader : readers_)
    if (reader.bounds) resource_->deallocate(std::exchange(reader.bounds, nullptr), sizeof(Bounds), 64);
}

// One thread does this once. The others see nothing of it before `ready_`.
void RangeSearch::Prepare(size_t context, std::span<const Batch> build, uint32_t rows, uint64_t free, const QueryState& query) {
  const auto places = Places(rows), words = (uint64_t{rows} + 63) / 64, bytes = Bytes(terms_, rows);
  const bool fits = from_disk_ ? bytes + readers_.size() * sizeof(Bounds) <= free / kShare : bytes <= free / kShare;
  if (places >= kPlaced || bytes > std::numeric_limits<std::size_t>::max() ||
      bytes > RangeLimits().max_index_bytes.load(std::memory_order_relaxed) || !fits)
    return off_.store(true, std::memory_order_relaxed);
  try {
    budget_->state()->AddSpare(this, [](void* self) noexcept { static_cast<RangeSearch*>(self)->GiveBack(); });
    registered_ = true;
    {
      const auto reading = Read(context);
      if (!reading) return;
      block_ = resource_->TryAllocate(static_cast<std::size_t>(bytes), 64);
      if (!block_) return off_.store(true, std::memory_order_relaxed);
      block_bytes_ = static_cast<std::size_t>(bytes);
      auto* at = static_cast<std::byte*>(block_);
      const auto take = [&]<class T>(T*& array, uint64_t count) { array = reinterpret_cast<T*>(std::exchange(at, at + count * sizeof(T))); };
      take(keys_, rows);
      take(times_, places);
      if (terms_.end) take(ends_, rows), take(tops_, places);
      take(absent_, words);
      take(state_, rows);
      take(rows_, places);
      std::fill_n(absent_, words, uint64_t{0});
      std::fill_n(state_, rows, uint32_t{0});
    }
    uint64_t begin = 0;
    for (const auto& batch : build) {
      const auto count = batch.num_rows();
      const auto values = Compute(build_values_, Columns(batch), 0, count);
      const auto reading = Read(context);
      if (!reading) return;
      const auto columns = Columns(values);
      ReadOrdered(build_values_.schema.fields[0].type, columns[0], 0, {keys_ + begin, static_cast<size_t>(count)});
      if (terms_.end) ReadOrdered(build_values_.schema.fields[1].type, columns[1], 0, {ends_ + begin, static_cast<size_t>(count)});
      // Without a begin or an end, a row fits nobody. No number can stand for that, since each can be a value.
      if (has_differences_) {
        for (size_t c = 0; c < columns.size(); ++c) {
          const auto& column = columns[c];
          const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
          auto& [least, most] = extremes_[c];
          const auto* numbers = (c ? ends_ : keys_) + begin;
          for (size_t i = 0; i < count; ++i)
            if (!valid || bits::GetBit(valid, column.offset + i)) least = std::min(least, numbers[i]), most = std::max(most, numbers[i]);
        }
      }
      for (const auto& column : columns)
        VisitNulls(column, count, [&](size_t i) { absent_[(begin + i) / 64] |= uint64_t{1} << ((begin + i) % 64), has_absent_ = true; });
      begin += count;
      if (query.IsTerminal()) return off_.store(true, std::memory_order_relaxed);
    }
    // All of the block, the pointers to it and `has_absent_` are written before this store. Who loads true with ready() sees them.
    ready_.store(true, std::memory_order_release);
  } catch (...) {
    // As in Bind().
    GiveBack();
  }
}

// Adds the tests to the state of a key. Returns all so far if this thread has to look whether an order is worth it now. Nobody
// else changes the key then until this thread writes its state again.
uint32_t RangeSearch::Claim(uint32_t head, uint32_t tests) const noexcept {
  const auto state = State(head);
  auto before = state.load(std::memory_order_relaxed);
  uint32_t after;
  do {
    if (before >= kWorking) return 0;
    after = static_cast<uint32_t>(std::min<uint64_t>(uint64_t{before} + tests, kWorking - 1));
  } while (!state.compare_exchange_weak(before, after, std::memory_order_relaxed));
  // To look costs up to as much as the tests so far. So it comes only when they have doubled.
  if (std::bit_width(before) == std::bit_width(after)) return 0;
  return state.compare_exchange_strong(after, kWorking, std::memory_order_relaxed) ? after : 0;
}

// The rows of a key stand in the order of the input, and stay so if they have the same time.
bool RangeSearch::Sort(uint32_t place, uint32_t count, const QueryState& query) noexcept {
  auto *times = times_ + place, *to_times = static_cast<int64_t*>(nullptr);
  auto *rows = rows_ + place, *to_rows = static_cast<uint32_t*>(nullptr);
  constexpr size_t kInsertion = 32;
  if (count <= kInsertion) {
    for (uint32_t i = 1; i < count; ++i) {
      const auto time = times[i];
      const auto row = rows[i];
      auto j = i;
      for (; j && times[j - 1] > time; --j) times[j] = times[j - 1], rows[j] = rows[j - 1];
      times[j] = time, rows[j] = row;
    }
    return true;
  }
  const auto bytes = size_t{count} * 12;
  auto* const scratch = resource_->TryAllocate(bytes, 64);
  if (!scratch) return false;
  to_times = static_cast<int64_t*>(scratch);
  to_rows = reinterpret_cast<uint32_t*>(to_times + count);
  const auto [least, most] = std::minmax_element(times, times + count);
  const auto low = static_cast<uint64_t>(*least), span = static_cast<uint64_t>(*most) - low;
  // One byte at a time, from the lowest, as far as the times differ.
  bool there = true;
  for (int shift = 0; shift < static_cast<int>(std::bit_width(span)) && !Stops(query); shift += 8) {
    std::array<uint32_t, 256> begins{};
    const auto digit = [&](int64_t time) { return ((static_cast<uint64_t>(time) - low) >> shift) & 255; };
    for (uint32_t i = 0; i < count; ++i) ++begins[digit(times[i])];
    std::exclusive_scan(begins.begin(), begins.end(), begins.begin(), uint32_t{0});
    for (uint32_t i = 0; i < count; ++i) {
      const auto to = begins[digit(times[i])]++;
      to_times[to] = times[i];
      to_rows[to] = rows[i];
    }
    std::swap(times, to_times);
    std::swap(rows, to_rows);
    there = !there;
  }
  if (!there) {
    std::copy_n(times, count, times_ + place);
    std::copy_n(rows, count, rows_ + place);
  }
  resource_->deallocate(scratch, bytes, 64);
  return !Stops(query);
}

bool RangeSearch::Stops(const QueryState& query) const noexcept { return gone_.load(std::memory_order_relaxed) || query.IsTerminal(); }

void RangeSearch::Publish(uint32_t head, uint32_t place, uint32_t count, const QueryState& query) noexcept {
  bool exact = true;
  if (terms_.end) {
    auto top = INT64_MIN;
    for (auto at = place; at < place + count; ++at) {
      if (at % 1024 == 0 && Stops(query)) return;
      const auto end = ends_[rows_[at]];
      exact &= end >= top;
      tops_[at] = top = std::max(top, end);
    }
  }
  rows_[place - 1] = count | (exact ? kExact : 0);
  if (const auto call = RangeLimits().before_publish.load(std::memory_order_relaxed)) call();
  // This store makes the order of the key visible. Find() and HasOrder() load the state with acquire, so who sees the place there
  // also sees the rows, times and tops that are written above.
  State(head).store(kPlaced + place, std::memory_order_release);
  RangeLimits().orders.fetch_add(1, std::memory_order_relaxed);
}

std::optional<RangeSearch::Place> RangeSearch::Find(const Reading& reading, uint32_t head, uint32_t row) const noexcept {
  const auto state = State(head).load(std::memory_order_acquire);
  if (state < kPlaced) return {};
  const auto begin = state - kPlaced, header = rows_[begin - 1], end = begin + (header & ~kExact);
  const auto& bounds = *reading.reader_->bounds;
  const auto low = bounds.low[row], high = bounds.high[row];
  if (low > high) return Place{begin, begin, true};
  auto from = low == INT64_MIN ? begin : FirstFrom(times_, begin, end, low);
  const auto to = high == INT64_MAX ? end : FirstFrom(times_, from, end, high + 1);
  if (terms_.end) from = std::min(to, std::max(from, FirstFrom(tops_, begin, end, bounds.reach[row])));
  return Place{from, to, (header & kExact) != 0};
}

Batch RangeSearch::Compute(const BoundPlan& plan, std::span<const Column> columns, uint64_t begin, uint32_t count, Selection rows) const {
  KernelScratch scratch(resource_.get());
  return Project(budget_, resource_.get(), scratch, plan, columns, begin, count, rows);
}

int64_t RangeSearch::KeyOf(const Batch& build, uint32_t row) const {
  int64_t key;
  const auto values = Compute(build_values_, Columns(build), row, 1);
  ReadOrdered(build_values_.schema.fields[0].type, Columns(values)[0], 0, {&key, 1});
  return key;
}

std::pmr::vector<int64_t> RangeSearch::KeysOf(std::span<const Column> both, std::span<const uint32_t> rows, uint32_t count) const {
  std::pmr::vector<int64_t> keys(rows.size(), resource_.get());
  const auto values = Compute(pair_key_, both, 0, count, rows);
  ReadOrdered(pair_key_.schema.fields[0].type, Columns(values)[0], 0, keys);
  return keys;
}
}  // namespace quixote::detail
