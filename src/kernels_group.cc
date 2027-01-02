// SPDX-License-Identifier: MIT
#include "collected.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_key.h"
#include "kernels_output.h"
#include "grouping.h"
#include "string_ops_view.h"
#include <cassert>
#include <numeric>

namespace quixote::detail {
namespace {
// Lookups consume 64-bit lanes. Strings use context-local IDs and floats use
// one representation for zero and one for NaN across every lookup backend.
template <class Fn>
void VisitGroupKey(GroupState& groups, KernelScratch& scratch, const BoundExpr& expr,
                   std::span<const Column> batch, uint64_t begin, uint64_t count,
                   Selection selection, Fn fn) {
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  if (!InternedGroupKey(expr.type) && !expr.type.is_floating() && !decimal) {
    VisitExpression(scratch, expr, batch, begin, count, selection, fn);
    return;
  }
  scratch.next = 0;
  const auto v = Evaluate(scratch, expr, batch, begin, count, selection);
  if (const auto row = FirstError(v, {}, count, selection, false))
    ThrowFailure(scratch, expr, batch, begin, count, *row);
  const bool interned = InternedGroupKey(expr.type);
  fn([&](uint64_t row) -> int64_t {
    if (expr.type.has_byte_offsets()) return groups.strings.Intern(*ReadString(v, row));
    if (decimal) {
      const Int128 value = ReadLane(v, row);
      if (interned) return groups.strings.Intern({reinterpret_cast<const char*>(&value), sizeof(value)});
      return Lane64(value, expr.type);
    }
    const auto lane = ReadLane(v, row);
    return expr.type == Type::Float32 ? FloatKey(Float32Value(lane)) : FloatKey(FloatValue(lane, expr.type));
  }, [&](uint64_t row) { return IsValid(v, row); });
}
}  // namespace

namespace {
// Of a large grouping, load the slot of a later row, and a little later the group it names.
constexpr size_t kSlotAhead = 32, kGroupAhead = 16;

// Interns the text of each row into every `stride`-th entry of `ids` and `valid`.
// Input is often sorted or clustered, and a string that repeats the one before
// needs neither its hash nor a probe. The others miss the cache several times
// each once the pool is large. Those loads overlap when a tile starts them
// together, one step of the lookup at a time.
void InternText(StringPool& pool, const StringColumnView& strings, uint64_t begin, size_t rows,
                Selection selection, size_t stride, int64_t* ids, uint8_t* valid) {
  constexpr size_t kTile = 64;
  std::string_view previous;
  int64_t previous_id = -1;
  std::array<std::string_view, kTile> texts;
  std::array<size_t, kTile> hashes;
  std::array<uint32_t, kTile> places;
  std::array<int64_t, kTile> run_ids;
  for (size_t first = 0; first < rows; first += kTile) {
    const auto last = std::min(rows, first + kTile);
    const bool large = pool.size() >= kLargeGrouping;
    // The run of each row whose ID is not known yet, from one.
    std::array<uint8_t, kTile> run_of{};
    size_t runs = 0;
    for (size_t r = first; r < last; ++r) {
      const auto text = strings.Get(begin + (selection ? (*selection)[r] : r));
      valid[r * stride] = text.has_value();
      ids[r * stride] = 0;
      if (!text) continue;
      if (!runs && previous_id >= 0 && *text == previous) {
        ids[r * stride] = previous_id;
        continue;
      }
      if (!runs || *text != texts[runs - 1]) {
        texts[runs] = *text;
        hashes[runs] = HashText(*text);
        if (large) pool.PrefetchSlot(hashes[runs]);
        ++runs;
      }
      run_of[r - first] = static_cast<uint8_t>(runs);
    }
    if (!runs) continue;
    if (large) {
      for (size_t i = 0; i < runs; ++i) places[i] = pool.PrefetchCandidate(hashes[i]);
      for (size_t i = 0; i < runs; ++i)
        if (places[i]) __builtin_prefetch(pool.Get(places[i] - 1).data(), 0, 1);
    }
    for (size_t i = 0; i < runs; ++i) run_ids[i] = pool.Intern(texts[i], hashes[i]);
    for (size_t r = first; r < last; ++r)
      if (const auto run = run_of[r - first]) ids[r * stride] = run_ids[run - 1];
    previous = texts[runs - 1];
    previous_id = run_ids[runs - 1];
  }
}

// Finds the strings of the texts that `known` has, and lists the other rows in `rest`. Returns how many those are. Reads the buffer of
// the column 16 bytes at a time, but never behind its end.
template <class Offset, bool nullable, bool chosen>
size_t FindShortTexts(const ShortTexts& known, const Column& column, uint64_t begin, size_t first, size_t count, Selection selection, size_t stride,
                      int64_t* ids, uint8_t* valid, uint32_t* rest) {
  const auto* const bytes = reinterpret_cast<const char*>(column.values.data());
  const auto* const offsets = column.offsets.data() + (column.offset + begin) * sizeof(Offset);
  const auto* const bitmap = reinterpret_cast<const uint8_t*>(column.validity.data());
  const auto readable = static_cast<int64_t>(column.values.size()) - static_cast<int64_t>(ShortText::kMost);
  size_t left = 0;
  for (size_t i = first; i < first + count; ++i) {
    const size_t row = chosen ? (*selection)[i] : i;
    std::array<Offset, 2> ends;
    std::memcpy(&ends, offsets + row * sizeof(Offset), sizeof(ends));
    const auto size = static_cast<size_t>(ends[1] - ends[0]);
    const bool present = !nullable || bits::GetBit(bitmap, column.offset + begin + row);
    valid[i * stride] = present;
    uint32_t id = 0;
    if (size <= ShortText::kMost) [[likely]] {
      const auto text = ends[0] <= readable ? ShortText::ReadAll(bytes + ends[0], size)
                                            : ShortText::Read(size ? std::string_view(bytes + ends[0], size) : std::string_view());
      id = known.Find(text, size);
    }
    // Zero under a NULL, as everywhere. Its bytes can be anything.
    ids[i * stride] = present ? int64_t{id} - 1 : 0;
    rest[left] = static_cast<uint32_t>(i);
    left += present && !id;
  }
  return left;
}

// Runs `make` and returns true, or returns false if the query does not have the memory that it takes.
template <class Make>
bool HasMemoryTo(Make make) {
  try {
    make();
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return false;
  }
  return true;
}

// Makes the table, if it takes little of the memory that is left.
bool MakeShortTexts(const KernelScratch& kernels, ShortTexts& known, size_t places) {
  return TakesLittle(kernels, ShortTexts::Bytes(places) / sizeof(uint32_t)) && HasMemoryTo([&] { known.Make(places); });
}

// What is known of the short texts of a key, or null if the next batch does better without that. Each context has one.
ShortTexts* ShortTextsOf(const KernelScratch& kernels, GroupScratch& scratch, size_t key, size_t rows) {
  if (rows < 256) return nullptr;
  auto& all = scratch.short_texts;
  while (all.size() <= key) all.emplace_back(all.get_allocator().resource());
  auto& known = all[key];
  return !known.Rests() && (known.places() || MakeShortTexts(kernels, known, ShortTexts::kPlaces)) ? &known : nullptr;
}

// The same as InternText for a column of plain texts, many of which are short and come again.
void InternShortTexts(const KernelScratch& kernels, ShortTexts& known, StringPool& pool, const Column& column, uint64_t begin, size_t rows,
                      Selection selection, size_t stride, int64_t* ids, uint8_t* valid) {
  constexpr size_t kTile = 256;
  std::array<uint32_t, kTile> rest, numbers;
  std::array<int64_t, kTile> new_ids;
  std::array<uint8_t, kTile> new_valid;
  const StringColumnView strings(column);
  const auto intern = [&](size_t left) {
    for (size_t i = 0; i < left; ++i) numbers[i] = selection ? (*selection)[rest[i]] : rest[i];
    InternText(pool, strings, begin, left, std::span<const uint32_t>(numbers).first(left), 1, new_ids.data(), new_valid.data());
    for (size_t i = 0; i < left; ++i) {
      ids[rest[i] * stride] = new_ids[i];
      const auto text = *strings.Get(begin + numbers[i]);
      if (text.size() <= ShortText::kMost) known.Add(ShortText::Read(text), text.size(), new_ids[i]);
    }
  };
  constexpr size_t kLook = 4 * kTile;
  size_t found = 0;
  for (size_t first = 0; first < rows; first += kTile) {
    const auto count = std::min(kTile, rows - first);
    const auto find = [&]<class Offset>() {
      const auto of = [&]<bool nullable>() {
        return selection ? FindShortTexts<Offset, nullable, true>(known, column, begin, first, count, selection, stride, ids, valid, rest.data())
                         : FindShortTexts<Offset, nullable, false>(known, column, begin, first, count, selection, stride, ids, valid, rest.data());
      };
      return column.validity.size() ? of.template operator()<true>() : of.template operator()<false>();
    };
    const auto left = column.offset_width == 8 ? find.template operator()<int64_t>() : find.template operator()<int32_t>();
    found += count - left;
    if (first + count == kLook && 2 * found < kLook &&
        !(known.WantsMore(kLook, found) && MakeShortTexts(kernels, known, ShortTexts::kMostPlaces))) {
      // The first rows tell that it does not pay. These have been looked for already, so the others only have to be interned.
      known.Judge(kLook, found);
      intern(left);
      const auto others = selection ? Selection(selection->subspan(kLook)) : Selection{};
      return InternText(pool, strings, begin + (selection ? 0 : kLook), rows - kLook, others, stride, ids + kLook * stride, valid + kLook * stride);
    }
    if (left) intern(left);
  }
  known.Judge(rows, found);
}

// The table of a key for the dictionary of `column`, or null if it would take much of the memory that is left. Each
// context has one.
EntryStrings* EntriesOf(const KernelScratch& kernels, GroupScratch& scratch, size_t key, const Column& column) {
  auto& all = scratch.entries;
  while (all.size() <= key) all.emplace_back(all.get_allocator().resource());
  if (auto* const same = scratch.KnownEntries(key, column)) return same;
  auto& known = all[key];
  known.dictionary.reset();
  if (known.ids.capacity() < column.children->length && !TakesLittle(kernels, column.children->length)) return nullptr;
  if (!HasMemoryTo([&] { known.ids.assign(column.children->length, 0); })) return nullptr;
  known.dictionary = column.children;
  return &known;
}

// Interns the strings of text key `key` into every `stride`-th entry of `ids` and `valid`.
void InternStrings(const KernelScratch& scratch, GroupState& groups, size_t key, const Column& column, uint64_t begin, size_t rows,
                   Selection selection, size_t stride, int64_t* ids, uint8_t* valid) {
  auto* known = Dictionary(column) ? EntriesOf(scratch, groups.scratch, key, column) : nullptr;
  if (!known) {
    if (auto* const short_texts = Dictionary(column) ? nullptr : ShortTextsOf(scratch, groups.scratch, key, rows))
      return InternShortTexts(scratch, *short_texts, groups.strings, column, begin, rows, selection, stride, ids, valid);
    return InternText(groups.strings, StringColumnView(column), begin, rows, selection, stride, ids, valid);
  }
  const StringColumnView texts(*Dictionary(column));
  const auto* numbers = column.values.data() + (column.offset + begin) * sizeof(uint32_t);
  const auto* bitmap = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  auto* strings = known->ids.data();
  // The entries that are new in a tile are interned together, because their places in a large pool miss the cache.
  constexpr size_t kTile = 256;
  std::array<uint32_t, kTile> entries, fresh;
  std::array<int64_t, kTile> fresh_ids;
  std::array<uint8_t, kTile> fresh_valid;
  for (size_t first = 0; first < rows; first += kTile) {
    const auto count = std::min(kTile, rows - first);
    size_t added = 0;
    for (size_t i = 0; i < count; ++i) {
      const auto row = selection ? (*selection)[first + i] : first + i;
      const bool present = !bitmap || bits::GetBit(bitmap, column.offset + begin + row);
      valid[(first + i) * stride] = present;
      if (!present) continue;
      std::memcpy(&entries[i], numbers + row * sizeof(uint32_t), sizeof(uint32_t));
      if (strings[entries[i]]) continue;
      strings[entries[i]] = 1;  // Listed. It gets its string below.
      fresh[added++] = entries[i];
    }
    if (added) {
      InternText(groups.strings, texts, 0, added, std::span<const uint32_t>(fresh).first(added), 1, fresh_ids.data(), fresh_valid.data());
      for (size_t i = 0; i < added; ++i) strings[fresh[i]] = static_cast<uint32_t>(fresh_ids[i] + 1);
    }
    for (size_t r = first; r < first + count; ++r)
      ids[r * stride] = valid[r * stride] ? int64_t{strings[entries[r - first]]} - 1 : 0;
  }
}

// Maps one batch for a state that appends groups: see GroupState::AllowAppending.
// A row is looked up only if its key is sampled. Any other row becomes a new
// group unless the row before it has the same key.
void AppendGroups(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
                  uint64_t begin, uint64_t count, Selection selection, GroupState& groups) {
  const auto rows = selection ? selection->size() : count;
  const auto keys = plan.keys.size();
  const size_t texts = std::ranges::count_if(plan.keys, [](const auto& key) { return key->type.has_byte_offsets(); });
  auto& work = groups.scratch;
  work.keys.resize(CheckedSize(rows, keys));
  work.valid.resize(work.keys.size());
  // The first `rows` hashes cover each row's whole key by value, so they do
  // not depend on the IDs the pool gives its strings. Each string's own hash
  // follows, for the pool.
  work.hashes.assign(CheckedSize(rows, 1 + texts), 0);
  auto* key_hashes = work.hashes.data();
  auto* text_hashes = key_hashes + rows;
  auto row_at = [&](size_t r) { return selection ? size_t((*selection)[r]) : r; };
  for (size_t c = 0, t = 0; c < keys; ++c) {
    const auto& expr = *plan.keys[c];
    if (expr.type.has_byte_offsets()) {
      const StringColumnView strings(input[expr.column]);
      for (size_t r = 0; r < rows; ++r) {
        const auto text = strings.Get(begin + row_at(r));
        const uint64_t hash = text ? HashText(*text) : 0;
        text_hashes[r * texts + t] = hash;
        work.valid[r * keys + c] = text.has_value();
        key_hashes[r] = HashGroupKey(key_hashes[r], static_cast<int64_t>(hash), text.has_value());
      }
      ++t;
      continue;
    }
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitGroupKey(groups, scratch, expr, input, begin, count, selection, [&](auto get, auto valid) {
        for (size_t r = 0; r < rows; ++r) {
          const auto row = index(r);
          const bool present = valid(row);
          const int64_t value = present ? get(row) : 0;
          work.keys[r * keys + c] = value;
          work.valid[r * keys + c] = present;
          key_hashes[r] = HashGroupKey(key_hashes[r], value, present);
        }
      });
    });
  }
  // A sampled key always gets the pool's one ID for each of its strings, so
  // its group is found again. So does any row in a column that does not
  // append. Other strings take a new ID without a lookup. A join often
  // repeats a string on adjacent rows; those share the ID.
  //
  // The columns' modes are chosen again after every block of rows, not once
  // per batch: a batch can hold 32,768 rows, and a context that appended a
  // whole batch of keys it already holds would store each of them twice.
  constexpr size_t kBlock = 1024;
  work.ids.resize(rows);
  for (size_t first = 0; first < rows; first += kBlock) {
    const auto last = std::min<size_t>(rows, first + kBlock);
    std::array<uint32_t, 64> added{};
    for (size_t c = 0, t = 0; c < keys; ++c) {
      const auto& expr = *plan.keys[c];
      if (!expr.type.has_byte_offsets()) continue;
      const bool appends = groups.AppendsText(t);
      const StringColumnView strings(input[expr.column]);
      StringValue previous;
      int64_t previous_id = 0;
      bool previous_interned = false;
      for (size_t r = first; r < last; ++r) {
        auto& lane = work.keys[r * keys + c];
        lane = 0;
        if (!work.valid[r * keys + c]) continue;
        const auto text = strings.Get(begin + row_at(r));
        const bool sampled = GroupState::Sampled(key_hashes[r]);
        const bool interned = sampled || !appends;
        if (text != previous || interned != previous_interned) {
          const auto hash = text_hashes[r * texts + t];
          const auto pooled = groups.strings.size();
          previous_id = interned ? groups.strings.Intern(*text, hash) : groups.strings.Append(*text, hash);
          if (sampled && t < added.size()) added[t] += size_t(previous_id) == pooled;
          previous = text;
          previous_interned = interned;
        }
        lane = previous_id;
        // The low validity bit says the key is present; the next says its
        // string was appended, so the row cannot match an existing group.
        if (!interned) work.valid[r * keys + c] |= 2;
      }
      ++t;
    }
    size_t runs = 0, sampled_runs = 0;
    for (size_t r = first; r < last; ++r) {
      auto* key = work.keys.data() + r * keys;
      auto* valid = work.valid.data() + r * keys;
      bool appended = false;
      for (size_t c = 0; c < keys; ++c) {
        appended |= (valid[c] & 2) != 0;
        valid[c] &= 1;
      }
      if (r && std::equal(key, key + keys, key - keys) && std::equal(valid, valid + keys, valid - keys)) {
        work.ids[r] = work.ids[r - 1];
        continue;
      }
      uint64_t hash = 0;
      for (size_t c = 0; c < keys; ++c) hash = HashGroupKey(hash, key[c], valid[c]);
      const bool sampled = GroupState::Sampled(key_hashes[r]);
      ++runs;
      sampled_runs += sampled;
      work.ids[r] = appended ? groups.AppendGroup({key, keys}, {valid, keys}, hash)
                             : groups.FindInterned({key, keys}, {valid, keys}, hash, sampled);
    }
    groups.ObserveSample(runs, sampled_runs, std::span(added).first(std::min(texts, added.size())));
  }
}
// Looks up the group of each row, in the first of `work.ids`.
void LookUp(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
            uint64_t count, Selection selection, GroupState& groups) {
  const auto rows = selection ? selection->size() : count;
  const auto keys = plan.keys.size();
  auto& work = groups.scratch;
  // Only a state that may append keeps a sample. An appended batch counts
  // its own, block by block; a looked-up batch is counted after it is mapped.
  const bool observe = groups.MayAppend() && !groups.Appending();
  const auto has_dictionary = [&](const auto& key) { return key->op == Op::Column && Dictionary(input[key->column]); };
  const auto groups_before = observe ? groups.size() : 0, strings_before = observe ? groups.strings.size() : 0;
  // For MapFixedKeys. The other ways ask for them themselves.
  if (!groups.Appending() && (keys == 3 || keys == 4)) PrepareTexts(scratch, plan, input, rows, groups);
  if (groups.Appending()) {
    AppendGroups(scratch, plan, input, begin, count, selection, groups);
  } else if (keys == 2 && (work.fast_pairs = std::ranges::none_of(plan.keys, has_dictionary) &&
                                          groups.MapBytePairs(input, begin, count, selection))) {
    // The two key bytes identify an exact tuple in the batch cache.
  } else if (groups.MapFixedKeys(input, begin, count, selection)) {
    // Fixed-width column keys were mapped directly from their physical lanes.
  } else if (keys == 1) {
    work.keys.resize(rows);
    work.valid.resize(rows);
    const auto& expr = *plan.keys[0];
    if (expr.op == Op::Column && expr.type.has_byte_offsets()) {
      InternStrings(scratch, groups, 0, input[expr.column], begin, rows, selection, 1,
                    work.keys.data(), work.valid.data());
    } else {
      VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitGroupKey(groups, scratch, expr, input, begin, count, selection, [&](auto get, auto valid) {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            work.valid[r] = valid(row);
            work.keys[r] = work.valid[r] ? get(row) : 0;
          }
        });
      });
    }
    const auto* key = work.keys.data();
    const auto* valid = work.valid.data();
    const auto hash = [=](size_t r) { return HashGroupKey(0, key[r], valid[r]); };
    const bool prefetch = groups.size() >= kLargeGrouping;
    for (std::size_t r = 0; r < rows; ++r) {
      if (prefetch) {
        if (r + kSlotAhead < rows) groups.PrefetchSlot(hash(r + kSlotAhead));
        if (r + kGroupAhead < rows) groups.PrefetchGroup(hash(r + kGroupAhead));
      }
      work.ids[r] = r && key[r] == key[r - 1] && valid[r] == valid[r - 1] ? work.ids[r - 1]
                                                                          : groups.FindOne(key[r], valid[r]);
    }
  } else {
    work.keys.resize(CheckedSize(rows, keys));
    work.valid.resize(work.keys.size());
    work.hashes.assign(rows, 0);
    for (std::size_t c = 0; c < keys; ++c) {
      const auto& expr = *plan.keys[c];
      if (expr.op == Op::Column && expr.type.has_byte_offsets()) {
        InternStrings(scratch, groups, c, input[expr.column], begin, rows, selection, keys,
                      work.keys.data() + c, work.valid.data() + c);
        for (std::size_t r = 0; r < rows; ++r)
          work.hashes[r] = HashGroupKey(work.hashes[r], work.keys[r * keys + c], work.valid[r * keys + c]);
        continue;
      }
      VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitGroupKey(groups, scratch, expr, input, begin, count, selection, [&](auto get, auto valid) {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            const bool present = valid(row);
            const int64_t value = present ? get(row) : 0;
            work.keys[r * keys + c] = value;
            work.valid[r * keys + c] = present;
            work.hashes[r] = HashGroupKey(work.hashes[r], value, present);
          }
        });
      });
    }
    const bool prefetch = groups.size() >= kLargeGrouping;
    for (std::size_t r = 0; r < rows; ++r) {
      if (prefetch) {
        if (r + kSlotAhead < rows) groups.PrefetchSlot(work.hashes[r + kSlotAhead]);
        if (r + kGroupAhead < rows) groups.PrefetchGroup(work.hashes[r + kGroupAhead]);
      }
      const std::span<const int64_t> key(work.keys.data() + r * keys, keys);
      const std::span<const uint8_t> valid(work.valid.data() + r * keys, keys);
      work.ids[r] = r && work.hashes[r] == work.hashes[r - 1] && std::equal(key.begin(), key.end(), key.data() - keys) &&
                            std::equal(valid.begin(), valid.end(), valid.data() - keys)
                        ? work.ids[r - 1]
                        : groups.FindOrInsert(key, valid, work.hashes[r]);
    }
  }
  if (observe) groups.ObserveLookups(std::span(work.ids).first(rows), groups_before, strings_before);
}

bool OneInteger(const BoundPlan& plan) {
  const auto& key = *plan.keys.front();
  return plan.keys.size() == 1 && key.op == Op::Column &&
      (key.type == Type::Int32 || key.type == Type::Int64 || key.type == Type::Date32);
}

// Whether the only key is an integer column without NULLs whose first rows rise. A context appends such keys to its
// groups without a lookup, as long as no batch comes out of order. That is faster than anything else.
bool Rises(const BoundPlan& plan, std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection) {
  if (!OneInteger(plan)) return false;
  const auto& column = input[plan.keys.front()->column];
  if (column.validity.size()) return false;
  // Keys in no order fall within a few rows.
  const auto rows = std::min<size_t>(selection ? selection->size() : count, 64);
  const auto rise = [&]<class T>() {
    const auto value = [&](size_t i) {
      T key;
      const uint64_t row = column.offset + begin + (selection ? (*selection)[i] : i);
      std::memcpy(&key, column.values.data() + row * sizeof(T), sizeof(T));
      return key;
    };
    for (size_t i = 1; i < rows; ++i) if (value(i) < value(i - 1)) return false;
    return true;
  };
  return plan.keys.front()->type == Type::Int64 ? rise.template operator()<int64_t>() : rise.template operator()<int32_t>();
}

// The group of each row, in the first of `work.ids`.
void MapRows(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
             uint64_t count, Selection selection, GroupState& groups) {
  // Groups that moved to arrays over the range of the keys come back with other numbers. See SmallKeys::Forget().
  assert(groups.scratch.small_keys.groups.empty() || !groups.DistinctWords());
  if (groups.Appending() || Rises(plan, input, begin, count, selection) ||
      !MapSmallKeys(scratch, plan, input, begin, count, selection, groups, LookUp))
    return LookUp(scratch, plan, input, begin, count, selection, groups);
  groups.scratch.fast_pairs = true;
}

// The rows of a batch that start a run, as bits. A search that needs no memory of the query cannot make one fail.
constexpr size_t kMostRunRows = 32'768, kRunTile = 1024;
using RunStarts = std::array<uint64_t, kMostRunRows / 64>;

// Finds the runs of a batch, if they are long enough to look up only their first rows, and returns how many. Else
// zero. It stops as soon as the runs are too short, and after such a batch the next ones go without a look, more of
// them each time. The first rows of the runs come to the end of `work.ids`, which nobody uses yet. `reuse` moves to
// each tile, so that a part which the keys repeat is computed once there too.
size_t FindRuns(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
                uint64_t count, Selection selection, GroupState& groups, RunStarts& starts, ReuseScope& reuse) try {
  auto& work = groups.scratch;
  const size_t rows = selection ? selection->size() : count;
  const bool fast_pairs = plan.keys.size() == 2 && work.fast_pairs;
  if (rows < 64 || rows > kMostRunRows || OneInteger(plan) || fast_pairs || groups.Appending() || !work.run_gauge.Look()) return 0;
  alignas(uint64_t) std::array<uint8_t, kRunTile> changed;
  const auto mark = [&](size_t first, size_t n) {
    const uint64_t tile_begin = selection ? begin : begin + first, tile_count = selection ? count : n;
    const auto tile = selection ? Selection(selection->subspan(first, n)) : selection;
    reuse.MoveTo(tile_begin, tile_count, tile);
    MarkKeyChanges(scratch, plan.keys, input, tile_begin, tile_count, tile, std::span(changed).first(n));
  };
  // The first rows of a small batch are looked at before, so that a search in vain costs little. In case of doubt the
  // search decides. In a large batch, one tile costs little enough.
  if (const size_t few = std::max<size_t>(64, rows / 8); few < std::min(rows, kRunTile)) {
    mark(0, few);
    if (2 * static_cast<size_t>(std::ranges::count(std::span(changed).first(few), uint8_t{1})) > few) {
      work.run_gauge.Miss();
      return 0;
    }
  }
  size_t runs = 0;
  for (size_t first = 0; first < rows; first += kRunTile) {
    const size_t n = std::min(kRunTile, rows - first);
    // The first row of a tile always starts a run.
    mark(first, n);
    std::fill(changed.begin() + n, changed.end(), uint8_t{0});
    for (size_t w = 0; w * 64 < n; ++w) {
      uint64_t bits = 0;
      for (size_t b = 0; b < 8; ++b) {
        uint64_t marks;
        std::memcpy(&marks, changed.data() + w * 64 + b * 8, sizeof(marks));
        bits |= (marks * 0x0102040810204080 >> 56) << (b * 8);  // The lowest bit of each byte.
      }
      starts[first / 64 + w] = bits;
      for (; bits; bits &= bits - 1) work.ids[runs++] = static_cast<uint32_t>(first + w * 64 + std::countr_zero(bits));
    }
    if (!RunGauge::Long(first + n, runs)) {
      work.run_gauge.Miss();
      return 0;
    }
  }
  work.run_gauge.Hit();
  if (selection) for (size_t i = 0; i < runs; ++i) work.ids[i] = (*selection)[work.ids[i]];
  std::copy_n(work.ids.begin(), runs, work.ids.begin() + (rows - runs));  // At most a third of the rows start a run.
  return runs;
} catch (const EngineError& error) {
  if (error.code() == ErrorCode::Cancelled) throw;
  // A key cannot be computed. The rows are looked up one by one, which finds the same fault again.
  groups.scratch.run_gauge.Miss();
  return 0;
}

// Afterwards `reuse` is for all rows of the batch again.
void MapGroups(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, uint64_t begin,
               uint64_t count, Selection selection, GroupState& groups, ReuseScope& reuse) {
  RunStarts starts;
  const size_t runs = FindRuns(scratch, plan, input, begin, count, selection, groups, starts, reuse);
  if (!runs) {
    reuse.MoveTo(begin, count, selection);
    return MapRows(scratch, plan, input, begin, count, selection, groups);
  }
  const std::span ids(groups.scratch.ids.data(), selection ? selection->size() : count);
  const Selection firsts(ids.last(runs));
  reuse.MoveTo(begin, count, firsts);
  MapRows(scratch, plan, input, begin, count, firsts, groups);
  reuse.MoveTo(begin, count, selection);
  // Now the group of each run, in their order. From the last one on, as each starts at or behind its number.
  size_t end = ids.size();
  for (size_t i = runs, w = (ids.size() + 63) / 64; w-- > 0;) {
    for (auto bits = starts[w]; bits;) {
      const size_t bit = std::bit_width(bits) - 1, start = w * 64 + bit;
      std::fill(ids.begin() + start, ids.begin() + end, ids[--i]);
      end = start;
      bits ^= uint64_t{1} << bit;
    }
  }
}
}  // namespace


namespace {
// The ranks of the entries of `column`, or null if `rows` more rows are not yet enough for that, if it would take much of the memory that is left, or if
// an entry that no row has leads out of the texts.
const EntryRanks* RanksOf(const KernelScratch& kernels, GroupScratch& scratch, size_t place, const Column& column, size_t rows) {
  // So many rows for each entry. Then the sort takes less than these rows did. MIN and MAX both count them, for each compares its texts.
  constexpr uint64_t kWorthIt = 4;
  const auto entries = column.children->length;
  if (!entries || entries >= EntryRanks::kNull) return nullptr;
  auto& all = scratch.ranks;
  auto at = std::ranges::find(all, place, &EntryRanks::place);
  if (at == all.end()) {
    if (!HasMemoryTo([&] { all.emplace_back(all.get_allocator().resource(), place); })) return nullptr;
    at = all.end() - 1;
  }
  auto& known = *at;
  if (known.dictionary.owner_before(column.children) || column.children.owner_before(known.dictionary)) {
    known.dictionary = column.children;
    known.rows = 0;
    known.given_up = false;
    known.of_entry.clear();
  }
  if (!known.of_entry.empty()) return &known;
  known.rows += rows;
  if (known.given_up || known.rows < kWorthIt * entries) return nullptr;
  known.given_up = true;
  if (!TakesLittle(kernels, 5 * entries) || !EntriesAreValid(*column.children)) return nullptr;
  const auto& texts = *Dictionary(column);
  known.given_up = !HasMemoryTo([&] {
    struct Entry { uint64_t start; uint16_t number; };  // Most texts differ in the first eight bytes.
    std::pmr::vector<Entry> order(all.get_allocator().resource());
    order.reserve(entries);
    known.entry_of.resize(entries);
    std::pmr::vector<uint16_t> ranks(entries, EntryRanks::kNull, all.get_allocator().resource());
    for (uint64_t i = 0; i < entries; ++i) {
      const auto text = StringAt(texts, i);
      if (!text) continue;
      uint64_t start = 0;
      for (size_t b = 0; b < 8; ++b) start = start << 8 | (b < text->size() ? static_cast<uint8_t>((*text)[b]) : 0);
      order.push_back({start, static_cast<uint16_t>(i)});
    }
    std::ranges::sort(order, [&](const Entry& a, const Entry& b) {
      return a.start != b.start ? a.start < b.start : *StringAt(texts, a.number) < *StringAt(texts, b.number);
    });
    for (size_t r = 0; r < order.size(); ++r) {
      ranks[order[r].number] = static_cast<uint16_t>(r);
      known.entry_of[r] = order[r].number;
    }
    known.of_entry = std::move(ranks);
  });
  return known.given_up ? nullptr : &known;
}

// MIN or MAX of a text column whose rows are numbers of dictionary entries. To read and compare the text of each row goes all over the dictionary.
// Where many rows share the entries, it is faster to put these in order once and to compare their ranks. Then one text for each group is left.
// False if that is not worth it here, also because there are too many groups for that.
bool ExtremesByRank(const KernelScratch& kernels, const BoundExpr& expr, const Vector& v, size_t rows, Selection selection, Accumulator* state,
                    size_t aggregates, GroupState& groups) {
  if ((expr.op != Op::Min && expr.op != Op::Max) || expr.left->op != Op::Column || !v.string_column || v.strings) return false;
  const auto& column = *v.string_column;
  if (!Dictionary(column) || groups.size() > rows / 4) return false;
  auto& scratch = groups.scratch;
  const auto* known = RanksOf(kernels, scratch, expr.left->column, column, rows);
  if (!known) return false;
  auto& best = scratch.best_ranks;
  const bool least = expr.op == Op::Min;
  // What stays here until the end must not be missing for the groups.
  if (best.capacity() < groups.size() && !TakesLittle(kernels, groups.size() * (sizeof(best.front()) / sizeof(uint32_t)))) return false;
  if (!HasMemoryTo([&] { best.assign(groups.size(), {least ? UINT32_MAX : 0, 0}); })) return false;
  const auto* numbers = column.values.data();
  const auto* ranks = known->of_entry.data();
  const auto visit = [&](auto better) {
    for (size_t r = 0; r < rows; ++r) {
      const uint64_t at = v.offset + (selection ? (*selection)[r] : r);
      if (v.validity && !bits::GetBit(v.validity, at)) continue;
      uint32_t entry;
      std::memcpy(&entry, numbers + at * sizeof(entry), sizeof(entry));
      const uint32_t rank = ranks[entry];
      if (rank == EntryRanks::kNull) continue;
      auto& group = best[scratch.ids[r]];
      group.rank = better(group.rank, rank);
      ++group.rows;
    }
  };
  if (least) visit([](uint32_t a, uint32_t b) { return std::min(a, b); });
  else visit([](uint32_t a, uint32_t b) { return std::max(a, b); });
  for (size_t id = 0; id < best.size(); ++id) {
    if (!best[id].rows) continue;
    auto& target = state[id * aggregates];
    AccumulateExtended(expr, Vector{.string_literal = *StringAt(*Dictionary(column), known->entry_of[best[id].rank])}, 0, target, nullptr, groups.aggregate_storage);
    target.count += best[id].rows - 1;
  }
  return true;
}
}  // namespace

// Not inlined: what stands around so small a loop must not decide how it is compiled.
[[gnu::noinline]] static void CountEachRow(std::span<const uint32_t> ids, Accumulator* states, size_t stride) {
  if (stride == 1) for (const auto id : ids) ++states[id].count;
  else for (const auto id : ids) ++states[id * stride].count;
}

void PrepareTexts(const KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input, size_t rows, GroupState& groups) {
  for (size_t c = 0; c < plan.keys.size(); ++c) {
    const auto& key = *plan.keys[c];
    if (key.op != Op::Column || !key.type.has_byte_offsets()) continue;
    if (Dictionary(input[key.column])) EntriesOf(scratch, groups.scratch, c, input[key.column]);
    else if (auto* const known = ShortTextsOf(scratch, groups.scratch, c, rows)) known->Offer();
  }
}

void AccumulateGroups(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, GroupState& groups, bool* mutated) {
  const std::size_t rows = CheckedSize(selection ? selection->size() : count);
  if (!rows) return;
  const auto keys = plan.keys.size(), aggregates = plan.values.size();
  ReuseScope reuse(scratch, ReuseScope::Outputs(scratch), begin, count, selection);
  auto& work = groups.scratch;
  work.ids.resize(rows);
  MapGroups(scratch, plan, input, begin, count, selection, groups, reuse);
  auto* state = groups.accumulators().data();
  const auto* ids = work.ids.data();
  auto mark_mutated = [&] {
    if (mutated) *mutated = true;
  };
  for (std::size_t c = 0; c < aggregates; ++c) {
    const auto& expr = *plan.values[c];
    // The values of a distinct aggregate are reduced once its operand's set is complete.
    if (IsDistinctAggregate(expr.op)) continue;
    if (!selection && groups.size() <= GroupState::small_groups &&
        (expr.op == Op::Sum || expr.op == Op::Avg) && expr.left->type.id() == TypeId::Decimal128 && !expr.exact_sum) {
      if (groups.ReuseDecimalColumn(plan, c)) {
        mark_mutated();
        continue;
      }
      // Evaluate and consume cache-sized blocks. Wide or nullable values keep their exact semantics. Kept results are
      // for whole batches, so what repeats in these values is computed again.
      for (uint64_t first = 0; first < count; first += 512) {
        const auto n = std::min<uint64_t>(512, count - first);
        scratch.next = 0;
        const auto v = Evaluate(scratch, *expr.left, input, begin + first, n, {}, true);
        if (const auto row = FirstError(v, {}, n, {}, false))
          ThrowFailure(scratch, *expr.left, input, begin + first, n, *row);
        mark_mutated();
        groups.AddDecimals(c, v, std::span(ids + first, n));
      }
      continue;
    }
    if (ExtendedAggregate(expr)) {
      scratch.next = 0;
      auto v = Evaluate(scratch,*expr.left,input,begin,count,selection);
      if (const auto row = FirstError(v, {}, count, selection, false))
        ThrowFailure(scratch, *expr.left, input, begin, count, *row);
      mark_mutated();
      if (expr.op == Op::KeepNumber) {
        KeepNumbers(expr, v, rows, selection, {ids, rows}, state + c, aggregates, groups.DecimalSlots(c));
        continue;
      }
      const bool wide = WideAggregate(expr);
      const auto [slots, width] = wide ? groups.DecimalSlots(c) : std::pair<DecimalSum*, size_t>{};
      if (AccumulateLanes(expr, v, rows, selection, {ids, state + c, aggregates, slots, width, groups.aggregate_storage})) continue;
      if (ExtremesByRank(scratch, expr, v, rows, selection, state + c, aggregates, groups)) continue;
      const bool prefetch = StoresBytes(expr.op) && groups.size() >= kLargeGrouping;
      for (size_t r = 0; r < rows; ++r) {
        if (prefetch) PrefetchStored(state + c, aggregates, groups.aggregate_storage, {ids, rows}, r);
        auto id = ids[r];
        AccumulateExtended(expr,v,selection ? (*selection)[r] : r,state[size_t(id)*aggregates+c],
                           wide ? &groups.Decimal(id,c) : nullptr, groups.aggregate_storage,
                           &groups.kept_strings);
      }
      continue;
    }
    if (expr.op == Op::CountRows) {
      mark_mutated();
      CountEachRow({ids, rows}, state + c, aggregates);
      continue;
    }
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitExpression(scratch, *expr.left, input, begin, count, selection, [&](auto get, auto valid) {
        mark_mutated();
        if (expr.op == Op::Count) {
          for (std::size_t r = 0; r < rows; ++r)
            state[std::size_t(ids[r]) * aggregates + c].count += valid(index(r));
        } else if (expr.exact_sum && expr.left->type.id() == TypeId::Decimal128) {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            if (valid(row)) AddExact(state[std::size_t(ids[r]) * aggregates + c], static_cast<Int128>(get(row)), true);
          }
        } else if (expr.exact_sum) {
          const bool is_unsigned = expr.left->type == Type::UInt64;
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            if (valid(row)) AddExactLane(state[std::size_t(ids[r]) * aggregates + c], static_cast<int64_t>(get(row)), is_unsigned);
          }
        } else if (expr.type.id() == TypeId::Decimal128) {
          bool failed = false;
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            if (valid(row)) {
              auto& target = state[std::size_t(ids[r]) * aggregates + c];
              failed |= ++target.count == 0;
              groups.Decimal(ids[r], c).Add(get(row));
            }
          }
          if (failed) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        } else {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            auto& target = state[std::size_t(ids[r]) * aggregates + c];
            const bool present = valid(row);
            target.count += present;
            target.sum += present ? static_cast<uint64_t>(get(row)) : 0;
          }
        }
      });
    });
  }
}

namespace {
std::pmr::vector<Column> ReduceKeys(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
                                    const BoundPlan& plan, const GroupState& groups, size_t begin, size_t count,
                                    uint64_t coded_text_mask = 0, uint64_t counted_text_mask = 0) {
  std::pmr::vector<Column> columns(resource);
  columns.reserve(plan.schema.fields.size());
  for (std::size_t c = 0; c < plan.keys.size(); ++c) {
    if (plan.keys[c]->type.has_byte_offsets()) {
      if (c < 64 && (counted_text_mask & (uint64_t{1} << c))) {
        columns.push_back(MakeStrings(budget, count, plan.keys[c]->type.offset_width(), [&](size_t r) {
          return groups.Valid(begin + r)[c] ? StringValue(std::string_view()) : std::nullopt;
        }));
        continue;
      }
      if (const auto* dict = groups.KeyDictionary(c)) {
        if (c < 64 && (coded_text_mask & (uint64_t{1} << c))) {
          auto values = MutableBuffer::Allocate(budget, CheckedSize(count, sizeof(uint32_t)));
          auto* out = reinterpret_cast<uint32_t*>(values.data());
          bool any_null = false;
          for (size_t r = 0; r < count; ++r) {
            if (groups.Valid(begin + r)[c]) out[r] = static_cast<uint32_t>(groups.Key(begin + r)[c]);
            else { out[r] = 0; any_null = true; }
          }
          Buffer validity;
          if (any_null) {
            const size_t bitmap_bytes = (count + 7) / 8;
            auto bits_buf = MutableBuffer::Allocate(budget, bitmap_bytes);
            std::memset(bits_buf.data(), 0, bitmap_bytes);
            for (size_t r = 0; r < count; ++r)
              if (groups.Valid(begin + r)[c]) bits_buf.data()[r / 8] |= std::byte(1u << (r % 8));
            validity = std::move(bits_buf).Freeze();
          }
          Column col(std::move(values).Freeze(), std::move(validity));
          col.children = groups.KeyDictionaries()[c];
          columns.push_back(std::move(col));
          continue;
        }
        const StringColumnView texts(*dict);
        columns.push_back(MakeStrings(budget, count, plan.keys[c]->type.offset_width(), [&](size_t r) -> StringValue {
          if (!groups.Valid(begin + r)[c]) return {};
          return texts.Get(static_cast<uint32_t>(groups.Key(begin + r)[c]));
        }));
      } else {
        columns.push_back(MakeStrings(budget, count, plan.keys[c]->type.offset_width(), [&](size_t r) -> StringValue {
          if (!groups.Valid(begin+r)[c]) return {};
          return groups.strings.Get(groups.Key(begin+r)[c]);
        }));
      }
      continue;
    }
    OutputColumn output(budget, plan.schema.fields[c], count);
    if (plan.keys[c]->type.id() == TypeId::Decimal128) {
      const bool interned = InternedGroupKey(plan.keys[c]->type);
      Write(output, plan.keys[c]->type, count, [](auto r) { return r; },
          [&](auto r) {
            const auto key = groups.Key(begin + r)[c];
            if (!interned) return Int128{key};
            Int128 value;
            const auto bytes = groups.strings.Get(key);
            std::memcpy(&value, bytes.data(), sizeof(value));
            return value;
          }, [&](auto r) { return groups.Valid(begin + r)[c] != 0; });
    } else {
      Write(output, plan.schema.fields[c].type, count, [](auto r) { return r; },
          [&](auto r) { return groups.Key(begin + r)[c]; },
          [&](auto r) { return groups.Valid(begin + r)[c] != 0; });
    }
    columns.push_back(output.Finish());
  }
  return columns;
}
}  // namespace

// Only keep the workers alive if their values need several batches and
// each key fits in one. Each worker contributes at most one piece per key.
size_t GroupNumberMerge::BatchBytes(std::span<const GroupContext> groups, size_t limit) {
  size_t total = 0, largest_group_bound = 0;
  for (const auto& group : groups) {
    size_t largest = 0;
    for (const auto& bytes : group.state->aggregate_storage.strings) {
      total += bytes.size();
      largest = std::max(largest, bytes.size());
    }
    largest_group_bound += largest;
    if (largest_group_bound > limit) return 0;
  }
  // Keep the output small even just above the limit. At that point a
  // full batch could double the live value bytes before any are released.
  if (total <= limit) return 0;
  const auto bytes = std::min(limit, total / 16);
  return largest_group_bound <= bytes ? bytes : 0;
}

GroupNumberMerge::GroupNumberMerge(BudgetResource* resource, std::span<const GroupContext> groups,
                                   GroupState& target, size_t batch_bytes, const QueryState* query)
    : batch_bytes_(batch_bytes), offsets_(resource), pieces_(resource) {
  const auto initial = target.size();
  size_t partials = 0;
  for (const auto& group : groups) partials += group.state->size();
  std::pmr::vector<uint32_t> ids(partials, resource);
  // The target is the largest table, so the identity mapping of its original
  // groups doubles as the list of rows to read from each smaller table.
  const auto rows = std::span(ids).first(initial);
  std::iota(rows.begin(), rows.end(), 0);
  auto remaining = std::span(ids).subspan(initial);
  CancelCheck check(query);
  for (const auto& group : groups) {
    const auto& from = *group.state;
    if (&from == &target || !from.size()) continue;
    check.Now();
    target.MapGroups(from, rows.first(from.size()), remaining.first(from.size()));
    remaining = remaining.subspan(from.size());
  }
  target.DropLookup();

  // Count the pieces of each group. Each cursor starts at the first piece
  // of its group and finishes at the first piece of the next one.
  offsets_.resize(target.size() + 1);
  for (auto id : ids) ++offsets_[id + 1];
  std::exclusive_scan(offsets_.begin(), offsets_.end(), offsets_.begin(), 0u);
  pieces_.resize(partials);
  size_t next = 0;
  const auto put = [&](const GroupState& from, size_t count) {
    for (const auto& state : from.accumulators().first(count)) {
      auto& cursor = offsets_[ids[next++] + 1];
      if (state.count) pieces_[cursor] = from.aggregate_storage.strings[state.sum];
      ++cursor;
    }
  };
  put(target, initial);
  for (const auto& group : groups) {
    if (&*group.state != &target) put(*group.state, group.state->size());
  }
}

Batch GroupNumberMerge::Output(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
                               const GroupState& target, size_t begin, const QueryState* query) const {
  // Keep all of a group's numbers in the same batch.
  size_t total = 0, count = 0;
  while (begin + count < target.size()) {
    size_t bytes = 0;
    for (auto piece : Pieces(begin + count)) bytes += piece.size();
    if (count && total + bytes > batch_bytes_) break;
    total += bytes;
    ++count;
  }
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count + 1, sizeof(int64_t)));
  auto* ends = reinterpret_cast<int64_t*>(offsets.data());
  ends[0] = 0;
  auto validity = MutableBuffer::Allocate(budget, (count + 7) / 8);
  std::memset(validity.data(), 0, validity.size());
  auto values = MutableBuffer::Allocate(budget, total);
  CancelCheck check(query);
  int64_t cursor = 0;
  for (size_t i = 0; i < count; ++i) {
    for (auto bytes : Pieces(begin + i)) {
      while (!bytes.empty()) {
        check.Now();
        const auto size = std::min<size_t>(bytes.size(), 1 << 20);
        std::memcpy(values.data() + cursor, bytes.data(), size);
        cursor += size;
        bytes.remove_prefix(size);
      }
    }
    ends[i + 1] = cursor;
    if (cursor != ends[i]) validity.data()[i / 8] |= std::byte(1u << (i % 8));
  }
  auto columns = ReduceKeys(budget, resource, target.plan, target, begin, count);
  columns.push_back({std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), 8});
  return MakeBatch(budget, target.plan.schema, count, columns);
}

Batch ReduceTuples(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
                   const BoundPlan& count_plan, const GroupState& tuples, size_t begin, size_t count,
                   uint64_t coded_text_mask) {
  auto columns = ReduceKeys(budget, resource, count_plan, tuples, begin, count, coded_text_mask);
  const auto counted = CountedKey(count_plan);
  OutputColumn output(budget, count_plan.schema.fields.back(), count);
  Write(output, Type::Int64, count, [](auto r) { return r; },
        [&](auto r) { return int64_t{counted == SIZE_MAX || tuples.Valid(begin + r)[counted]}; },
        [](auto) { return true; });
  columns.push_back(output.Finish());
  return coded_text_mask ? MakeUncheckedBatch(budget, count_plan.schema, count, columns)
                         : MakeBatch(budget, count_plan.schema, count, columns);
}

Batch ReduceGroups(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    const BoundPlan& plan, const GroupState& groups, std::size_t begin, std::size_t count, const QueryState* query,
    uint64_t coded_text_mask, uint64_t counted_text_mask) {
  auto columns = ReduceKeys(budget, resource, plan, groups, begin, count, coded_text_mask, counted_text_mask);
  const auto aggregates = plan.values.size();
  for (std::size_t c = 0; c < aggregates; ++c) {
    const auto& field = plan.schema.fields[plan.keys.size() + c];
    const bool sum = plan.values[c]->op == Op::Sum;
    const auto* state = groups.accumulators().data() + begin * aggregates + c;
    const auto& expr = *plan.values[c];
    if (expr.exact_sum)
      for (size_t r = 0; r < count; ++r) if (!FitsResult(state[r * aggregates], expr.type)) ThrowSumOverflow(expr.place);
    if (field.type.is_nested() && KeepsKey(expr.op)) {
      columns.push_back(DecodeKeys(budget, field.type, count, [&](size_t r) -> StringValue {
        const auto& a = state[r*aggregates];
        return a.count ? StringValue(groups.aggregate_storage.strings[a.sum]) : std::nullopt;
      }, query));
      continue;
    }
    if (field.type.is_nested()) {
      columns.push_back(PackCells(budget, field.type, count, [&](size_t r) {
        const auto& a = state[r*aggregates];
        return a.count ? DecodeCell(field.type, groups.aggregate_storage.strings[a.sum]) : CellValue{};
      }));
      continue;
    }
    if (field.type.has_byte_offsets()) {
      columns.push_back(MakeStrings(budget, count, field.type.offset_width(), [&](size_t r) -> StringValue {
        auto& a = state[r*aggregates];
        return a.count ? StringValue(groups.aggregate_storage.strings[a.sum]) : std::nullopt;
      }));
      continue;
    }
    OutputColumn output(budget, field, count);
    if (ExtendedAggregate(expr)) {
      const bool wide = WideAggregate(expr);
      Write(output,field.type,count,[](auto r){return r;},[&](auto r){
        return FinishExtended(expr, state[r * aggregates], wide ? &groups.Decimal(begin + r, c) : nullptr,
                              &groups.aggregate_storage);
      },[&](auto r){return AggregateValid(expr.op, state[r*aggregates]);});
    } else if (expr.exact_sum && field.type.id() == TypeId::Decimal128) {
      Write(output, field.type, count, [](auto r) { return r; }, [=](auto r) { return ExactTotal(state[r * aggregates]); },
            [=](auto r) { return state[r * aggregates].count != 0; });
    } else if (field.type.id() == TypeId::Decimal128) {
      bool failed = false;
      Write(output, field.type, count, [](auto r) { return r; },
          [&](auto r) {
            Int128 value = 0;
            failed |= !groups.Decimal(begin + r, c).Get(field.type, value);
            return value;
          }, [=](auto r) { return state[r * aggregates].count != 0; });
      if (failed) ThrowAt(expr.place, ErrorCode::Invalid, "decimal sum overflow");
    } else {
      Write(output, field.type, count, [](auto r) { return r; },
          [=](auto r) { return std::bit_cast<int64_t>(sum ? state[r * aggregates].sum : state[r * aggregates].count); },
          [=](auto r) { return !sum || state[r * aggregates].count != 0; });
    }
    columns.push_back(output.Finish());
  }
  return coded_text_mask ? MakeUncheckedBatch(budget, plan.schema, count, columns)
                         : MakeBatch(budget, plan.schema, count, columns);
}
}  // namespace quixote::detail
