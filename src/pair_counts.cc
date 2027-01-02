// SPDX-License-Identifier: MIT
#include "pair_counts.h"

#include <algorithm>
#include <bit>
#include <limits>
#include <utility>

#include "distinct_group.h"
#include "kernels.h"
#include "kernels_ext.h"
#include "kernels_visit.h"

namespace quixote::detail {
namespace {
BoundPlan ByKeys(const BoundPlan& pairs, const BoundPlan& count, bool counts) {
  BoundPlan plan{{{pairs.schema.fields.begin(), pairs.schema.fields.begin() + static_cast<std::ptrdiff_t>(count.keys.size())}, pairs.schema.metadata}};
  plan.keys.assign(pairs.keys.begin(), pairs.keys.begin() + static_cast<std::ptrdiff_t>(count.keys.size()));
  plan.aggregate = true;
  if (counts) {
    plan.values.push_back(std::make_shared<const BoundExpr>(BoundExpr{Op::CountRows, Type::Int64, false}));
    plan.schema.fields.push_back({"count", Type::Int64, false, {}});
  }
  return plan;
}
}  // namespace

std::function<void()>& AfterLastPairs() {
  static std::function<void()> hook;
  return hook;
}

bool PairCounts::Takes(const BoundPlan& pairs, const BoundPlan& count) {
  if (pairs.keys.size() != count.keys.size() + 1 || !pairs.values.empty()) return false;
  const auto& type = pairs.keys.back()->type;
  // Few values are possible, or they have no place in 64 bits.
  return !InternedGroupKey(type) && type != Type::Boolean && !(type.integer_bits() && type.integer_bits() <= 16);
}

PairCounts::KeySample PairCounts::Sample(const GroupState& pairs, size_t begin, size_t end, size_t keys, std::pmr::memory_resource* memory) {
  constexpr size_t kPairs = 16384;
  constexpr double kNewShare = 0.05;
  KeySample sample{std::pmr::vector<uint64_t>(memory)};
  auto& hashes = sample.hashes;
  for (size_t id = begin, step = std::max<size_t>(1, (end - begin) / kPairs); id < end; id += step) hashes.push_back(pairs.RadixKeyHash(id, keys));
  const auto pairs_seen = hashes.size();
  std::ranges::sort(hashes);
  double once = 0, twice = 0;
  size_t kept = 0;
  for (size_t first = 0, next = 0; first < hashes.size(); first = next) {
    while (next < hashes.size() && hashes[next] == hashes[first]) ++next;
    once += next - first == 1;
    twice += next - first == 2;
    hashes[kept++] = hashes[first];
  }
  hashes.resize(kept);
  // The latter is the estimate of Good and Turing, the former that of Chao.
  sample.keys = once <= kNewShare * static_cast<double>(pairs_seen) ? static_cast<double>(kept) + once * once / (2 * std::max(1.0, twice)) : std::numeric_limits<double>::infinity();
  return sample;
}

PairCounts::Together PairCounts::Compare(const KeySample& a, const KeySample& b) {
  constexpr size_t kFew = 8;  // With fewer keys it can be a matter of luck.
  constexpr auto kNobodyKnows = std::numeric_limits<double>::infinity();
  size_t both = 0;
  for (size_t i = 0, j = 0; i < a.hashes.size() && j < b.hashes.size();) {
    const auto x = a.hashes[i], y = b.hashes[j];
    both += x == y;
    i += x <= y;
    j += y <= x;
  }
  const auto least = std::min(a.hashes.size(), b.hashes.size());
  const bool apart = least >= kFew && 4 * both < least;
  if (!both) return {kNobodyKnows, apart};
  const auto each = std::max(a.keys, b.keys), all = static_cast<double>(a.hashes.size()) * static_cast<double>(b.hashes.size()) / static_cast<double>(both);
  // If that is far more than each of them expects, the keys are not spread over the rows.
  return {all <= 2 * each ? std::max(each, all) : kNobodyKnows, apart};
}

PairCounts::PairCounts(std::pmr::memory_resource* resource, std::shared_ptr<QueryBudget> budget, const BoundPlan& pairs, const BoundPlan& count,
                       size_t contexts, size_t partitions, size_t block_rows)
    : resource_(resource), keys_(count.keys.size()), count_(count), plan_(ByKeys(pairs, count, true)), plain_(ByKeys(pairs, count, false)),
      x_(pairs.keys.back()), counts_missing_(count.values.front()->op == Op::CountRows && x_->nullable),
      parts_(resource, std::move(budget), DistinctParts::Kind::Pair, false, contexts, partitions, block_rows, DistinctState::SmallSetRows().load(std::memory_order_relaxed) / 2),
      tables_(kTables, resource), contexts_(resource), shared_(resource) {
  for (auto& table : tables_) table.Init(resource_, count_);
  for (size_t i = 0; i < contexts; ++i) contexts_.emplace_back(resource_).keys.Init(resource_, plan_);
}

void PairCounts::Number(const GroupState& keys, std::pmr::vector<int64_t>& numbers) {
  const auto first = numbers.size();
  numbers.resize(keys.size());
  for (size_t key = first; key < keys.size(); ++key) {
    const auto hash = keys.RadixKeyHash(key);
    const size_t table = hash >> (64 - std::countr_zero(kTables));
    std::lock_guard lock(locks_[table].mutex);
    auto& numbered = *tables_[table].state;
    const auto before = numbered.size();
    numbers[key] = numbered.FindOrAdd(keys, key) * int64_t{kTables} + static_cast<int64_t>(table);
    if (numbered.size() > before) keys_numbered_.fetch_add(1, std::memory_order_relaxed);
  }
}

void PairCounts::Miss(Context& c, int64_t number) {
  const auto at = static_cast<size_t>(number);
  if (c.missing.size() <= at) c.missing.resize(std::max(at + 1, 2 * c.missing.size()));
  c.missing[at] = 1;
}

void PairCounts::Take(size_t context, GroupContext& from) {
  auto& c = contexts_[context];
  if (from.state && from.state->size()) {
    auto& pairs = *from.state;
    pairs.MaterializeDistinct();
    pairs.ExpandOrderedSums();
    // The texts of the keys have numbers in the table of the pairs. So these find the different keys, and only they look at a text.
    GroupState keys(resource_, count_, &*from.key_storage);
    std::pmr::vector<uint32_t> ids(pairs.size(), resource_);
    std::pmr::vector<int64_t> pair(keys_ + 1, resource_);
    std::pmr::vector<uint8_t> valid(keys_ + 1, resource_);
    for (size_t id = 0; id < pairs.size(); ++id) {
      pairs.ReadKeys(id, pair, valid);
      uint64_t hash = 0;
      for (size_t k = 0; k < keys_; ++k) hash = HashGroupKey(hash, pair[k], valid[k]);
      ids[id] = keys.FindOrInsert(std::span(pair).first(keys_), std::span(valid).first(keys_), hash);
    }
    keys.TakeTexts(pairs);
    std::pmr::vector<int64_t> numbers(resource_);
    Number(keys, numbers);
    c.lanes.resize(kTileRows);
    c.keys_of_rows.resize(kTileRows);
    for (size_t id = 0; id < pairs.size();) {
      size_t taken = 0;
      for (; id < pairs.size() && taken < kTileRows; ++id) {
        const auto number = numbers[ids[id]];
        pairs.ReadKeys(id, pair, valid);
        if (!valid[keys_]) {
          Miss(c, number);
          continue;
        }
        c.keys_of_rows[taken] = number;
        c.lanes[taken++] = pair[keys_];
      }
      if (taken) parts_.AddPairs(context, std::span(c.keys_of_rows).first(taken), std::span(c.lanes).first(taken));
    }
  }
  from.Reset();
  c.taken = true;
}

void PairCounts::Add(size_t context, KernelScratch& scratch, std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection) {
  auto& c = contexts_[context];
  const size_t total = selection ? selection->size() : static_cast<size_t>(count);
  if (!total) return;
  rows_added_.fetch_add(total, std::memory_order_relaxed);
  auto& keys = *c.keys.state;
  AccumulateGroups(scratch, plain_, input, begin, count, selection, keys);
  if (keys.size() > c.numbers.size()) Number(keys, c.numbers);
  const auto* const groups = keys.scratch.ids.data();
  c.lanes.resize(kTileRows);
  c.keys_of_rows.resize(kTileRows);
  for (size_t tile = 0; tile < total; tile += kTileRows) {
    const size_t rows = std::min(kTileRows, total - tile);
    const uint64_t from = selection ? begin : begin + tile, slice = selection ? count : rows;
    const Selection chosen = selection ? Selection(selection->subspan(tile, rows)) : Selection();
    scratch.next = 0;
    const auto values = x_->op == Op::Column ? ColumnVector(x_->type, input[x_->column], from) : Evaluate(scratch, *x_, input, from, slice, chosen);
    if (x_->op != Op::Column)
      if (const auto error = FirstError(values, {}, slice, chosen, false)) ThrowFailure(scratch, *x_, input, from, slice, *error);
    auto *const lanes = c.lanes.data(), *const numbers = c.keys_of_rows.data();
    ReadLanes(x_->type, values, rows, chosen, lanes);
    size_t taken = 0;
    int64_t last_number = 0, last = 0;
    VisitValidity(values, [&](auto valid) {
      for (size_t r = 0; r < rows; ++r) {
        const auto number = c.numbers[groups[tile + r]], x = lanes[r];
        if (!valid(chosen ? (*chosen)[r] : r)) {
          Miss(c, number);
          continue;
        }
        numbers[taken] = number;
        lanes[taken] = x;
        taken += !taken | (number != last_number) | (x != last);
        last_number = number;
        last = x;
      }
    });
    if (taken) parts_.AddPairs(context, std::span(c.keys_of_rows).first(taken), std::span(c.lanes).first(taken));
  }
}

std::optional<bool> PairCounts::Return(GroupContext& to, const BoundPlan& pairs) {
  const auto part = next_part_.fetch_add(1, std::memory_order_relaxed);
  if (part >= parts_.partitions()) return {};
  if (!to.state) to.Init(resource_, pairs);
  auto& groups = *to.state;
  // The keys of a number as they are in these groups, once one of its pairs has come.
  std::pmr::vector<int64_t> keys(resource_), pair(keys_ + 1, resource_);
  std::pmr::vector<uint8_t> known(resource_), valid(keys_ + 1, resource_);
  const auto add = [&](size_t number, std::optional<int64_t> x) {
    if (known.size() <= number) known.resize(number + 1), keys.resize((number + 1) * keys_);
    const auto& table = *tables_[number % kTables].state;
    const auto id = number / kTables;
    const auto here = std::span(keys).subspan(number * keys_, keys_);
    if (!std::exchange(known[number], 1))
      for (size_t k = 0; k < keys_; ++k) {
        const auto lane = table.Key(id)[k];
        here[k] = table.Valid(id)[k] && InternedGroupKey(count_.keys[k]->type) ? groups.InternKey(table.KeyText(k, lane)) : lane;
      }
    std::ranges::copy(here, pair.begin());
    std::ranges::copy(table.Valid(id), valid.begin());
    pair[keys_] = x.value_or(0);
    valid[keys_] = x.has_value();
    groups.FindOrInsert(pair, valid, groups.HashKeys(pair, valid));
  };
  parts_.EachRowOf(part, [&](const DistinctParts::Rows& rows) {
    for (size_t r = 0; r < rows.count; ++r) add(static_cast<size_t>(rows.words[2 * r]), rows.words[2 * r + 1]);
  });
  if (!part)
    for (const auto& c : contexts_)
      for (size_t number = 0; number < c.missing.size(); ++number) if (c.missing[number]) add(number, {});
  return counted_.fetch_add(1, std::memory_order_acq_rel) + 1 == parts_.partitions();
}

std::optional<bool> PairCounts::Flush(std::span<GroupContext> groups) {
  const auto context = next_flush_.fetch_add(1, std::memory_order_relaxed);
  if (context >= contexts_.size()) return {};
  auto& c = contexts_[context];
  if (!c.taken) Take(context, groups[context]);
  parts_.Flush(context);
  c.keys.Reset();
  if (flushes_.fetch_add(1, std::memory_order_acq_rel) + 1 < contexts_.size()) return false;
  for (const auto& table : tables_) {
    keys_found_ += table.state->size();
    end_ = std::max(end_, table.state->size() * kTables);
  }
  if (end_ > kOwnCounts) std::pmr::vector<std::atomic<int64_t>>(end_, resource_).swap(shared_);
  stage_.store(Stage::Count, std::memory_order_release);
  if (const auto& hook = AfterLastPairs()) hook();
  return true;
}

std::optional<bool> PairCounts::Count(size_t context, size_t max_rows) {
  auto& c = contexts_[context];
  const bool own = shared_.empty();
  for (size_t done = 0; done < max_rows;) {
    if (c.part == SIZE_MAX) {
      if (next_part_.load(std::memory_order_relaxed) >= parts_.partitions()) return {};
      if ((c.part = next_part_.fetch_add(1, std::memory_order_relaxed)) >= parts_.partitions()) {
        c.part = SIZE_MAX;
        return {};
      }
      c.progress = {};
      if (own) c.counts.resize(end_);
    }
    size_t seen = 1;
    const bool over = parts_.Finish(context, c.progress, c.part, 1, max_rows - done, [&](const DistinctParts::Rows& rows) {
      if (own) for (size_t r = 0; r < rows.count; ++r) ++c.counts[static_cast<size_t>(rows.words[2 * r])];
      else for (size_t r = 0; r < rows.count; ++r) shared_[static_cast<size_t>(rows.words[2 * r])].fetch_add(1, std::memory_order_relaxed);
      seen += rows.count;
    });
    done += seen;
    if (!over) return false;
    c.part = SIZE_MAX;
    if (counted_.fetch_add(1, std::memory_order_acq_rel) + 1 == parts_.partitions()) {
      stage_.store(Stage::AddUp, std::memory_order_release);
      return true;
    }
  }
  return false;
}

std::optional<bool> PairCounts::AddUp() {
  const auto place = next_table_.fetch_add(1, std::memory_order_relaxed);
  if (place >= kTables) return {};
  const auto counts = tables_[place].state->accumulators();
  for (size_t key = 0; key < counts.size(); ++key) {
    const auto number = key * kTables + place;
    uint64_t all = shared_.empty() ? 0 : static_cast<uint64_t>(shared_[number].load(std::memory_order_relaxed));
    bool missing = false;
    for (const auto& c : contexts_) {
      if (number < c.counts.size()) all += static_cast<uint64_t>(c.counts[number]);
      missing |= number < c.missing.size() && c.missing[number];
    }
    counts[key].count = all + (missing && counts_missing_);
  }
  // A few keys go on in one batch, and for these one context puts the tables together.
  if (keys_found_ > kMostKeys) tables_[place].state->DropLookup();
  return added_up_.fetch_add(1, std::memory_order_acq_rel) + 1 == kTables;
}

std::pmr::vector<GroupContext>& PairCounts::Finish() {
  if (keys_found_ <= kMostKeys) {
    for (auto& table : std::span(tables_).subspan(1)) {
      tables_.front().state->Merge(*table.state, 0, table.state->size());
      table.Reset();
    }
    tables_.front().state->DropLookup();
  }
  return tables_;
}
}  // namespace quixote::detail
