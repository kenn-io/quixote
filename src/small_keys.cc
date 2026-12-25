// SPDX-License-Identifier: MIT
#include "small_keys.h"
#include "grouping.h"
#include "kernels_visit.h"
#include "runtime.h"
#include "string_ops_view.h"

namespace quixote::detail {
namespace {
constexpr uint64_t kMostPlaces = uint64_t{1} << 16, kFewPlaces = uint64_t{1} << 14;
constexpr size_t kSample = 1024;
// In the table for a moment: a place that the present batch is the first to use, before and after it is listed.
constexpr uint32_t kNew = UINT32_MAX, kListed = kNew - 1;

struct Range {
  int64_t least = INT64_MAX, greatest = INT64_MIN;
  bool empty() const { return least > greatest; }
  // The digits of the values and of NULL. More than any table has places if there are too many.
  uint64_t size() const {
    if (empty()) return 1;
    const auto span = static_cast<uint64_t>(greatest) - static_cast<uint64_t>(least);
    return span < kMostPlaces ? span + 2 : kMostPlaces + 1;
  }
  bool Has(const Range& other) const { return other.empty() || (least <= other.least && other.greatest <= greatest); }
  void Add(const Range& other) {
    least = std::min(least, other.least);
    greatest = std::max(greatest, other.greatest);
  }
};
Range RangeOf(const SmallKeys::Digit& digit) {
  return digit.size > 1 ? Range{digit.least, digit.least + (int64_t{digit.size} - 2)} : Range{};
}

// Both append a digit to the place of each row. That of a value outside of the range is wrong, so AddIntegers returns
// the range that the values have.
[[gnu::noinline]] Range AddIntegers(KernelScratch& scratch, const BoundExpr& key, std::span<const Column> input,
                                    uint64_t begin, uint64_t count, Selection selection, const SmallKeys::Digit& digit,
                                    std::span<uint32_t> places) {
  Range range;
  const auto before = static_cast<uint32_t>(digit.least) - 1;
  VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&, size = digit.size](auto index) {
    VisitExpression(scratch, key, input, begin, count, selection, [&](auto get, auto present) {
      auto least = range.least, greatest = range.greatest;
      for (size_t r = 0; r < places.size(); ++r) {
        const auto row = index(r);
        const bool here = present(row);
        const int64_t value = here ? get(row) : 0;
        places[r] = places[r] * size + (here ? static_cast<uint32_t>(value) - before : 0);
        least = here && value < least ? value : least;
        greatest = here && value > greatest ? value : greatest;
      }
      range = {least, greatest};
    });
  });
  return range;
}

[[gnu::noinline]] void AddEntries(const Column& column, uint64_t begin, Selection selection, uint32_t size,
                                  std::span<uint32_t> places) {
  const auto* entries = column.values.data() + (column.offset + begin) * sizeof(uint32_t);
  const auto* bitmap = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  const auto add = [&](auto index, auto present) {
    for (size_t r = 0; r < places.size(); ++r) {
      const uint64_t row = index(r);
      uint32_t entry;
      std::memcpy(&entry, entries + row * sizeof(entry), sizeof(entry));
      places[r] = places[r] * size + (present(row) ? entry + 1 : 0);
    }
  };
  VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
    if (bitmap) add(index, [&](uint64_t row) { return bits::GetBit(bitmap, column.offset + begin + row); });
    else add(index, [](uint64_t) { return true; });
  });
}

// Whether a batch of so many rows probably has at least as many as there are different places, judged by its first ones.
// If all of p places are equally likely, about n * n / 2p of n rows repeat an earlier one. If there are more places than
// rows, most rows are the first at theirs. Then the next batches show whether they come again.
[[gnu::noinline]] bool Repeat(std::span<const uint32_t> places, uint64_t rows) {
  std::array<uint64_t, kMostPlaces / 64> seen{};
  size_t repeats = 0;
  for (const auto place : places) {
    auto& word = seen[place / 64];
    const auto bit = uint64_t{1} << (place % 64);
    repeats += (word & bit) != 0;
    word |= bit;
  }
  return 2 * repeats * rows >= places.size() * places.size();
}

// Whether something takes little of the memory that a query has left. Only then a table is made, or the lists for new
// places. A query must not fail because of them, where the groups themselves would still fit.
bool TakesLittle(const KernelScratch& scratch, uint64_t numbers) {
  if (!scratch.query) return true;
  const auto& memory = *scratch.query->budget()->state();
  const auto left = memory.limit - std::min<uint64_t>(memory.limit, memory.used.load(std::memory_order_relaxed));
  return numbers * sizeof(uint32_t) <= left / 64;
}

// Computes the place of each row in `ids`, and makes a table that has all of them. False if the keys take too many
// values. A key that cannot be computed also only means that the caller goes another way, which finds the same fault.
bool FindPlaces(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
                uint64_t count, Selection selection, SmallKeys& known, bool repeated, std::span<uint32_t> ids) {
  const size_t keys = plan.keys.size();
  std::array<const Column*, SmallKeys::kMostKeys> texts{};
  // The table is cleared for each new dictionary, so it must be small beside the rows too. A filter can leave few rows
  // of each batch, though, and many batches share a dictionary. See Paid for tables that are not used for long.
  const uint64_t most = std::clamp<uint64_t>(4 * uint64_t{ids.size()}, kFewPlaces, kMostPlaces);
  uint64_t entries = 1;
  bool same = !known.groups.empty();
  for (size_t c = 0; c < keys; ++c) {
    const auto& key = *plan.keys[c];
    if (key.op == Op::Column && Dictionary(input[key.column])) {
      texts[c] = &input[key.column];
      const uint64_t size = texts[c]->children->length + 1;
      if (size > most / entries) return false;
      entries *= size;
      const auto& before = known.digits[c].dictionary;
      same = same && !before.owner_before(texts[c]->children) && !texts[c]->children.owner_before(before);
    } else if (InternedGroupKey(key.type) || key.type.is_floating() || key.type.id() == TypeId::Decimal128) {
      return false;
    }
  }
  if (!known.gauge.Look()) return false;

  const auto give_up = [&] {
    known.GiveUp();
    return false;
  };
  // Gives the digits their sizes for these ranges of the integers.
  uint64_t places = 0;
  const auto lay = [&](const std::array<Range, SmallKeys::kMostKeys>& ranges) {
    if (!known.groups.empty()) {
      if (!known.Paid()) return false;
      known.gauge.Hit();
      known.groups.clear();
    }
    std::array<uint64_t, SmallKeys::kMostKeys> sizes;
    places = entries;
    for (size_t c = 0; c < keys; ++c) {
      sizes[c] = texts[c] ? texts[c]->children->length + 1 : ranges[c].size();
      if (texts[c]) continue;
      if (sizes[c] > most / places) return false;
      places *= sizes[c];
    }
    for (size_t c = 0; c < keys; ++c) {
      auto& digit = known.digits[c];
      digit = {.least = ranges[c].empty() ? 0 : ranges[c].least};
      if (texts[c]) {
        digit.dictionary = texts[c]->children;
      } else if (const auto room = static_cast<int64_t>(sizes[c] / 16);
                 room && ranges[c].least > INT64_MIN + room && ranges[c].greatest < INT64_MAX - room &&
                 places / sizes[c] * (sizes[c] + 2 * room) <= most) {
        // Later rows often have values a little beyond those of the first ones.
        places = places / sizes[c] * (sizes[c] + 2 * room);
        sizes[c] += 2 * room;
        digit.least -= room;
      }
      digit.size = static_cast<uint32_t>(sizes[c]);
    }
    return TakesLittle(scratch, places);
  };
  const auto sample = ids.first(std::min(ids.size(), kSample));
  std::array<Range, SmallKeys::kMostKeys> ranges;
  if (!same) {
    for (size_t c = 0; c < keys; ++c)
      if (!texts[c])
        ranges[c] = AddIntegers(scratch, *plan.keys[c], input, begin, selection ? count : sample.size(),
                                selection ? Selection(selection->first(sample.size())) : selection, {}, sample);
    if (!lay(ranges)) return give_up();
  }
  // Computes the places of the first rows, as many as there is room for. False if one is outside of a range.
  const auto place = [&](std::span<uint32_t> to) {
    const auto rows = selection ? Selection(selection->first(to.size())) : selection;
    std::ranges::fill(to, 0);
    bool fits = true;
    for (size_t c = 0; c < keys; ++c) {
      const auto& digit = known.digits[c];
      if (texts[c]) {
        AddEntries(*texts[c], begin, rows, digit.size, to);
        continue;
      }
      ranges[c] = RangeOf(digit);
      const auto seen = AddIntegers(scratch, *plan.keys[c], input, begin, selection ? count : to.size(), rows, digit, to);
      fits = fits && ranges[c].Has(seen);
      ranges[c].Add(seen);
    }
    return fits;
  };
  // Where hardly any row repeats an earlier place, a table only costs time and memory. The table or the batch before can
  // have shown already that they do.
  if (known.groups.empty() && !known.Paid() && !repeated) {
    place(sample);
    if (!Repeat(sample, ids.size())) return give_up();
  }
  // The range of the sample, or that of the batches before, can be too small. Then a second pass has the right one.
  for (int pass = 0; !place(ids); ++pass)
    if (pass || !lay(ranges)) return give_up();
  if (known.groups.empty()) {
    known.groups.assign(places, 0);
    known.rows = known.first_rows = 0;
  }
  return true;
}
}  // namespace

bool MapSmallKeys(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
                  uint64_t count, Selection selection, GroupState& groups, LookUpRows look_up) {
  auto& known = groups.scratch.small_keys;
  auto& all_ids = groups.scratch.ids;
  const std::span ids(all_ids.data(), selection ? selection->size() : count);
  if (plan.keys.size() > SmallKeys::kMostKeys) return false;
  const uint64_t size = groups.size();
  const bool repeated = size >= known.last_groups && (size - known.last_groups) * 3 < known.last_rows;
  known.last_groups = size;
  known.last_rows = ids.size();
  size_t added = 0;
  try {
    if (!FindPlaces(scratch, plan, input, begin, count, selection, known, repeated, ids)) return false;
    for (const auto place : ids) {
      if (known.groups[place]) continue;
      known.groups[place] = kNew;
      ++added;
    }
    if (added) {
      if (!TakesLittle(scratch, 3 * added)) {
        known.GiveUp();
        return false;
      }
      known.added.resize(added);
      known.first.resize(added);
      known.ids.resize(added);
      added = 0;
      for (size_t r = 0; r < ids.size(); ++r) {
        auto& group = known.groups[ids[r]];
        if (group != kNew) continue;
        group = kListed;  // It gets its group below.
        known.added[added] = ids[r];
        known.first[added++] = selection ? (*selection)[r] : static_cast<uint32_t>(r);
      }
    }
  } catch (const EngineError& error) {
    known.GiveUp();
    if (error.code() == ErrorCode::Cancelled) throw;
    return false;
  }
  known.rows += ids.size();
  known.first_rows += added;
  if (added) {
    // The lookup writes to the array of all rows, which has their places now. So it gets another one meanwhile.
    all_ids.swap(known.ids);
    try {
      look_up(scratch, plan, input, begin, count, Selection(std::span<const uint32_t>(known.first).first(added)), groups);
    } catch (...) {
      all_ids.swap(known.ids);
      known.GiveUp();
      throw;
    }
    all_ids.swap(known.ids);
    for (size_t i = 0; i < added; ++i) known.groups[known.added[i]] = known.ids[i] + 1;
  }
  const auto* const found = known.groups.data();
  for (auto& id : ids) id = found[id] - 1;
  return true;
}
}  // namespace quixote::detail
