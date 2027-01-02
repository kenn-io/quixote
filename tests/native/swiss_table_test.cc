// SPDX-License-Identifier: MIT
#include "swiss_table.h"
#include "group_keys.h"
#include "memory.h"
#include "check.h"
#include "run_test.h"
#include <array>
#include <numeric>
#include <optional>
#include <span>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using Key = std::optional<int64_t>;

// The adapter owns keys; SwissTable owns only lookup metadata and group IDs.
struct Keys {
  // Whether a batch goes to SwissTable::map, or through its steps one by one as in a join.
  static inline bool one_call = false;
  explicit Keys(std::pmr::memory_resource* resource) : stored(resource) {}
  std::pmr::vector<Key> stored;
  std::span<const Key> input;
  SwissTable::EqualImpl equal = [this](int n, const uint16_t* selection,
      const uint32_t* groups, uint32_t* mismatches, uint16_t* output, void*) {
    *mismatches = 0;
    for (int i = 0; i < n; ++i) {
      const auto row = selection ? selection[i] : i;
      CHECK(groups[row] < stored.size());
      if (input[row] != stored[groups[row]]) output[(*mismatches)++] = row;
    }
  };
  SwissTable::AppendImpl append = [this](int n, const uint16_t* selection, void*) {
    for (int i = 0; i < n; ++i) stored.push_back(input[selection[i]]);
  };

  void Map(SwissTable& table, swiss_util::TempVectorStack& scratch,
           std::span<const Key> values, std::span<const uint32_t> hashes,
           std::span<uint32_t> groups) {
    input = values;
    if (one_call) return table.map(values.size(), hashes.data(), groups.data(), &scratch, equal, append, nullptr);
    std::array<uint8_t, 128> matches{};
    std::array<uint8_t, 1024> slots{};
    std::array<uint16_t, 1024> missing{};
    table.early_filter(values.size(), hashes.data(), matches.data(), slots.data());
    table.find(values.size(), hashes.data(), matches.data(), slots.data(), groups.data(),
               &scratch, equal, nullptr);
    uint32_t count = 0;
    for (uint16_t i = 0; i < values.size(); ++i)
      if (!(matches[i / 8] & (1u << (i % 8)))) missing[count++] = i;
    table.map_new_keys(count, missing.data(), hashes.data(), slots.data(), groups.data(),
                       &scratch, equal, append, nullptr);
  }
};

void DuplicatesNullsAndStampCollisions() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  {
    SwissTable table(&resource);
    swiss_util::TempVectorStack scratch(&resource, 64 * 1024);
    Keys keys(&resource);
    const std::array<Key, 8> values{7, {}, 7, 0, {}, -1, 0, -1};
    const std::array<uint32_t, 8> hashes{UINT32_MAX, UINT32_MAX, UINT32_MAX, UINT32_MAX,
                                      UINT32_MAX, UINT32_MAX, UINT32_MAX, UINT32_MAX};
    std::array<uint32_t, 8> groups{};
    keys.Map(table, scratch, values, hashes, groups);
    const std::array<uint32_t, 8> expected{0, 1, 0, 2, 1, 3, 2, 3};
    CHECK(groups == expected);
    CHECK(keys.stored.size() == 4);
    // The second lookup must find existing keys, including a zero-row tail.
    keys.Map(table, scratch, values, hashes, groups);
    CHECK(groups == expected);
    keys.Map(table, scratch, {}, {}, {});
    CHECK(keys.stored.size() == 4);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

// A resize can interrupt a batch with both new rows and unresolved matches.
// Compare vector-sized probes and scalar tails after more inserts and retries.
void MixedRetriesAcrossGrowth() {
  auto* resource = std::pmr::new_delete_resource();
  SwissTable table(resource);
  swiss_util::TempVectorStack scratch(resource, 8192);
  Keys keys(resource);
  const std::array<Key, 19> values{0, 1, {}, 1, 0, 2, 3, 2, 4, {}, 5, 6, 7, 8, 9, 6, 10, 11, 12};
  std::array<uint32_t, values.size()> hashes, groups;
  hashes.fill(UINT32_MAX);
  keys.Map(table, scratch, values, hashes, groups);
  CHECK(keys.stored.size() == 14);
  std::array<uint8_t, values.size()> slots{};
  std::array<uint8_t, 3> matches{};
  table.early_filter(values.size(), hashes.data(), matches.data(), slots.data());
  for (size_t i = 0; i < values.size(); ++i) {
    CHECK(keys.stored.at(groups[i]) == values[i]);
    uint8_t match, slot;
    table.early_filter(1, &hashes[i], &match, &slot);
    CHECK(match == 1 && ((matches[i / 8] >> (i % 8)) & 1) == match && slots[i] == slot);
    uint32_t again;
    keys.Map(table, scratch, {&values[i], 1}, {&hashes[i], 1}, {&again, 1});
    CHECK(again == groups[i]);
  }
}

// A table can get its size at once or grow in larger steps. It must find all groups after that, and grow again.
void LargerStepsKeepTheGroups() {
  auto* resource = std::pmr::new_delete_resource();
  swiss_util::TempVectorStack scratch(resource, 64 * 1024);
  SwissTable table(resource);
  Keys keys(resource);
  std::vector<uint32_t> known;  // The group of each key.
  // Maps the keys from zero on.
  const auto map = [&](uint32_t count) {
    std::vector<Key> values;
    std::vector<uint32_t> hashes, groups(count);
    for (uint32_t k = 0; k < count; ++k) {
      values.push_back(k);
      // Every fifth key starts in the last block, and overflows into the first.
      hashes.push_back(k % 5 ? k * 2654435769u : UINT32_MAX);
    }
    keys.Map(table, scratch, values, hashes, groups);
    for (uint32_t k = 0; k < count; ++k) {
      CHECK(keys.stored.at(groups[k]) == values[k]);
      if (k == known.size()) known.push_back(groups[k]);
      CHECK(known[k] == groups[k]);
    }
    CHECK(keys.stored.size() == known.size());
  };
  // A table of 2^n blocks is full with 4 * 2^n groups while it is small.
  map(40);
  CHECK(table.log_blocks() == 4);
  table.reserve(200);  // Without spare memory it stays as it is.
  CHECK(table.log_blocks() == 4);
  table.share(uint64_t{1} << 40, 16);
  table.reserve(200);
  CHECK(table.log_blocks() == 6);
  map(200);
  CHECK(table.log_blocks() == 6);
  table.reserve(10);  // Never smaller.
  // Full, it grows by two doublings, and by one when the memory has become scarce.
  map(300);
  CHECK(table.log_blocks() == 8);
  table.share(0, 16);
  map(1024);
  CHECK(table.log_blocks() == 9);
  // The numbers of the groups take three bytes from 2^14 blocks on.
  table.share(uint64_t{1} << 40, 16);
  table.reserve(200'000);
  CHECK(table.log_blocks() == 15);
  map(1024);
}

// The larger step is for tables that take at most an eighth of the free memory together, at their new size.
void LargerStepsKeepToTheirShare() {
  auto* resource = std::pmr::new_delete_resource();
  swiss_util::TempVectorStack scratch(resource, 64 * 1024);
  struct Case { uint64_t free; uint32_t groups; int size; };
  // Four blocks of 16 bytes and 64 behind them are 128 bytes, 16 blocks are 320. One block is full with four groups,
  // two with 8, four with 16. A single batch can need several steps.
  for (const auto [free, groups, size] : {Case{8 * 16 * 128, 4, 2}, Case{8 * 16 * 128 - 1, 4, 1},
                                          Case{8 * 16 * 320, 16, 4}, Case{8 * 16 * 320 - 1, 16, 3},
                                          // 64 blocks take 24 bytes each, because their numbers have two bytes.
                                          Case{8 * 16 * 1600, 64, 6}, Case{8 * 16 * 1600 - 1, 64, 5}}) {
    SwissTable table(resource);
    Keys keys(resource);
    table.share(free, 16);
    std::vector<Key> values;
    std::vector<uint32_t> hashes, ids(groups);
    for (uint32_t k = 0; k < groups; ++k) {
      values.push_back(k);
      hashes.push_back(k * 2654435769u);
    }
    keys.Map(table, scratch, values, hashes, ids);
    CHECK(table.log_blocks() == size && keys.stored.size() == groups);
  }
}

// The first of two equal new keys fills the table. The second must find it after the larger step.
void EqualNewKeysAcrossALargerStep() {
  auto* resource = std::pmr::new_delete_resource();
  swiss_util::TempVectorStack scratch(resource, 8192);
  SwissTable table(resource);
  Keys keys(resource);
  table.share(uint64_t{1} << 40, 1);
  const std::array<Key, 8> values{0, 1, 2, 3, 3, 0, 4, 4};
  const std::array<uint32_t, 8> hashes{1u << 30, 1u << 30, UINT32_MAX, UINT32_MAX, UINT32_MAX, 1u << 30, 7, 7};
  std::array<uint32_t, 8> groups;
  for (size_t first = 0; first < values.size(); first += first ? 5 : 3) {
    const size_t n = first ? 5 : 3;
    keys.Map(table, scratch, std::span(values).subspan(first, n), std::span(hashes).subspan(first, n), std::span(groups).subspan(first, n));
  }
  CHECK(table.log_blocks() == 2 && keys.stored.size() == 5);
  for (size_t i = 0; i < values.size(); ++i) CHECK(keys.stored.at(groups[i]) == values[i]);
}

void MixedHomeBlocksAfterOverflow() {
  auto* resource = std::pmr::new_delete_resource();
  SwissTable table(resource);
  swiss_util::TempVectorStack scratch(resource, 64 * 1024);
  Keys keys(resource);
  // Start at the last block and overflow into the first. Some hashes that
  // collide on entry split into different blocks as the table grows.
  const std::array<Key, 20> values{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, {}, 10, 11, 12, 13, 14, 15, 16, 17, 18};
  const std::array<uint32_t, 20> hashes{
      0xf0000000, 0xf1000000, 0xf2000000, 0xf3000000, 0xf4000000,
      0xf5000000, 0xf6000000, 0xf7000000, 0xf8000000, 0xf9000000,
      0, 1, 2, 0xc0000000, 0xc1000000, 0xc2000000, 0, 1, 2, 3};
  std::array<uint32_t, 20> first, again;
  keys.Map(table, scratch, values, hashes, first);
  keys.Map(table, scratch, values, hashes, again);
  CHECK(first == again && keys.stored.size() == values.size());
  for (size_t i = 0; i < values.size(); ++i) CHECK(keys.stored[again[i]] == values[i]);
}

void OverflowWrapAndCompactIdGrowth() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 32 << 20);
  BudgetResource resource(budget);
  for (bool collide : {true, false}) {
    SwissTable table(&resource);
    swiss_util::TempVectorStack scratch(&resource, 64 * 1024);
    Keys keys(&resource);
    // Mixed hashes exercise 8-, 16- and 24-bit IDs. Make the highest IDs
    // overflow from the last block into the first, including a scalar tail.
    const uint32_t total = collide ? 257 : 70003;
    auto hash = [&](uint32_t value) {
      return collide || value >= total - 17 ? UINT32_MAX : value * 2654435761u;
    };
    std::array<Key, 1024> values;
    std::array<uint32_t, 1024> hashes, groups;
    std::vector<uint32_t> expected(total);
    for (uint32_t start = 0; start < total; start += 1024) {
      const auto n = std::min(1024u, total - start);
      for (uint32_t i = 0; i < n; ++i) {
        values[i] = start + i;
        hashes[i] = hash(start + i);
      }
      keys.Map(table, scratch, std::span(values).first(n), std::span(hashes).first(n),
               std::span(groups).first(n));
      for (uint32_t i = 0; i < n; ++i) {
        CHECK(keys.stored[groups[i]] == values[i]);
        expected[start + i] = groups[i];
      }
    }
    CHECK(keys.stored.size() == total);
    std::vector<int64_t> stored;
    for (const auto& key : keys.stored) stored.push_back(*key);
    std::vector<uint8_t> stored_valid(total, 1);
    std::array<int64_t, 1024> raw;
    std::array<uint8_t, 1024> valid;
    valid.fill(1);
    std::array<uint16_t, 1024> missing;
    std::array<uint8_t, 1024> slots;
    for (uint32_t start = 0; start < total; start += 1024) {
      const auto n = std::min(1024u, total - start);
      for (uint32_t i = 0; i < n; ++i) {
        const auto value = total - 1 - start - i;
        raw[i] = value;
        values[i] = value;
        hashes[i] = hash(value);
      }
      keys.Map(table, scratch, std::span(values).first(n), std::span(hashes).first(n),
               std::span(groups).first(n));
      for (uint32_t i = 0; i < n; ++i) CHECK(groups[i] == expected[total - 1 - start - i]);
      groups.fill(UINT32_MAX);
      CHECK(table.find_one_batch(n, hashes.data(), raw.data(), valid.data(), stored.data(),
                                 stored_valid.data(), slots.data(), groups.data(), missing.data()) == 0);
      for (uint32_t i = 0; i < n; ++i) CHECK(groups[i] == expected[total - 1 - start - i]);
    }
    CHECK(keys.stored.size() == total);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void AllocationAndCallbackFailuresUnwind() {
  auto ledger = std::make_shared<MemoryLedger>();
  for (bool fail_append : {false, true}) {
    auto budget = std::make_shared<QueryBudget>(ledger, fail_append ? 1 << 20 : 67 << 10);
    BudgetResource resource(budget);
    bool failed = false;
    {
      SwissTable table(&resource);
      swiss_util::TempVectorStack scratch(&resource, 64 * 1024);
      Keys keys(&resource);
      if (fail_append) keys.append = [](int, const uint16_t*, void*) {
        throw EngineError(ErrorCode::IO, "source keys unavailable");
      };
      std::array<Key, 1024> values;
      std::array<uint32_t, 1024> hashes, groups;
      for (uint32_t i = 0; i < 1024; ++i) { values[i] = i; hashes[i] = UINT32_MAX; }
      try { keys.Map(table, scratch, values, hashes, groups); }
      catch (const EngineError& e) {
        CHECK(e.code() == (fail_append ? ErrorCode::IO : ErrorCode::ResourceLimit));
        failed = true;
      }
      CHECK(failed);
      CHECK(scratch.AllocatedSize() == 0);
      // Failed contexts are destroyed, never resumed.
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

// A batch is searched for known keys first, unless most rows of the one before started a group. Both ways lead to the
// same groups, and one batch of known keys is enough to go back.
void BatchesOfNewAndKnownKeys() {
  struct Rows {
    std::vector<int64_t> stored;
    std::vector<uint8_t> valid;
    const int64_t* keys;
    const uint8_t* present;
    int inserted_first = 0;  // Rows that were compared while they were inserted, and not in a search before.
  };
  const SwissTable::EqualImpl equal = [](int n, const uint16_t* selected, const uint32_t* groups, uint32_t* mismatches,
                                         uint16_t* out, void* context) {
    auto& rows = *static_cast<Rows*>(context);
    if (selected) rows.inserted_first += n;
    *mismatches = DifferentKeys(1, n, selected, groups, {rows.keys, rows.present}, {rows.stored.data(), rows.valid.data()}, out);
  };
  const SwissTable::AppendImpl append = [](int n, const uint16_t* selected, void* context) {
    auto& rows = *static_cast<Rows*>(context);
    for (int i = 0; i < n; ++i) {
      rows.stored.push_back(rows.keys[selected[i]]);
      rows.valid.push_back(rows.present[selected[i]]);
    }
  };
  auto* resource = std::pmr::new_delete_resource();
  constexpr int n = 200;
  for (const bool one : {false, true}) {
    SwissTable table(resource);
    swiss_util::TempVectorStack scratch(resource, 64 * 1024);
    Rows rows;
    // Maps `count` keys from `first` on, each `times` times in a row. The last one is NULL. Returns how many rows were not
    // searched for first.
    const auto map = [&](int first, int count, int times) {
      std::vector<int64_t> keys;
      std::vector<uint8_t> present;
      std::vector<uint32_t> hashes, groups(count * times);
      for (int i = 0; i < count * times; ++i) {
        const bool null = i / times == count - 1;
        keys.push_back(null ? 0 : first + i / times);
        present.push_back(!null);
        hashes.push_back(null ? 0 : keys.back() * 2654435769u);
      }
      rows.keys = keys.data();
      rows.present = present.data();
      rows.inserted_first = 0;
      const SwissTable::OneKey key{keys.data(), present.data(), rows.stored.data(), rows.valid.data()};
      table.map(groups.size(), hashes.data(), groups.data(), &scratch, equal, append, &rows, one ? &key : nullptr);
      for (size_t i = 0; i < groups.size(); ++i)
        CHECK(rows.stored.at(groups[i]) == keys[i] && rows.valid.at(groups[i]) == present[i]);
      CHECK(table.num_inserted() == rows.stored.size());
      return rows.inserted_first;
    };
    map(0, n, 1);
    CHECK(rows.stored.size() == n);
    map(n, n, 1);
    CHECK(rows.stored.size() == 2 * n - 1);  // NULL is known.
    CHECK(map(n, n, 1) >= n);  // The last batch had new keys. So these known ones are found on the way to insert them.
    CHECK(map(n, n, 1) < n / 4);
    // Half of the rows are new. Then one of eight, while each new key has eight rows.
    map(n + n / 2, n, 1);
    CHECK(map(0, n, 1) < n / 4);
    map(4 * n, n / 2, 8);
    CHECK(map(0, n, 1) < n / 4);
    CHECK(rows.stored.size() == 2 * n - 1 + n / 2 + n / 2 - 1);
  }
}

// The search for a key that is not there passes full blocks and compares keys with the same seven bits of the hash. Its
// insertion does not do that again.
void InsertionStartsWhereTheSearchEnded() {
  auto* resource = std::pmr::new_delete_resource();
  for (const bool one : {false, true}) {
    SwissTable table(resource);
    swiss_util::TempVectorStack scratch(resource, 64 * 1024);
    Keys keys(resource);
    int compared = 0;
    const SwissTable::EqualImpl equal = [&](int n, const uint16_t* selected, const uint32_t* groups,
                                            uint32_t* mismatches, uint16_t* out, void* context) {
      compared += n;
      keys.equal(n, selected, groups, mismatches, out, context);
    };
    table.share(uint64_t{1} << 40, 1);
    table.reserve(100);
    // Each key starts in the last block, which is full after eight of them, and goes on in the first ones.
    for (int64_t key = 0; key < 100; ++key) {
      const Key value = key;
      const uint8_t valid = 1;
      const uint32_t hash = UINT32_MAX;
      uint32_t group;
      uint16_t row = 0;
      uint8_t match, slot;
      std::vector<int64_t> stored;
      for (const auto& known : keys.stored) stored.push_back(*known);
      const std::vector<uint8_t> stored_valid(stored.size(), 1);
      keys.input = {&value, 1};
      if (one) {
        CHECK(table.find_one_batch(1, &hash, &key, &valid, stored.data(), stored_valid.data(), &slot, &group, &row) == 1);
      } else {
        table.early_filter(1, &hash, &match, &slot);
        table.find(1, &hash, &match, &slot, &group, &scratch, equal, nullptr);
        CHECK(!match && compared == key);
      }
      compared = 0;
      table.map_new_keys(1, &row, &hash, &slot, &group, &scratch, equal, keys.append, nullptr);
      CHECK(compared == 0 && group == key && keys.stored.size() == size_t(key) + 1);
    }
  }
}

// Rows differ if one of their keys does, or only whether it is valid. The result may replace the selection.
void KeysDifferInOnePlace() {
  for (const size_t width : {1, 2, 3, 4, 5, 9}) {
    std::pmr::vector<int64_t> stored;
    std::pmr::vector<uint8_t> stored_valid;
    std::vector<int64_t> keys(width, 7);
    std::vector<uint8_t> valid(width, 1);
    std::vector<uint16_t> selected{0};
    // Group 0 has the keys of row 0. Row 1 + 2 * c has another key in place c, and row 2 + 2 * c a NULL there.
    for (size_t c = 0; c < width; ++c) {
      for (const bool null : {false, true}) {
        keys.resize(keys.size() + width, 7);
        valid.resize(valid.size() + width, 1);
        if (null) valid[valid.size() - width + c] = 0;
        else keys[keys.size() - width + c] += int64_t{1} << 32;
      }
    }
    const KeyRows rows{keys.data(), valid.data()};
    CHECK(AppendKeys(width, 1, selected.data(), rows, stored, stored_valid) == 1);
    const int count = 1 + 2 * width;
    const std::vector<uint32_t> groups(count, 0);
    std::vector<uint16_t> all(count), other(count);
    std::iota(all.begin(), all.end(), 0);
    const auto expected = std::vector(all.begin() + 1, all.end());
    const auto check = [&](const uint16_t* selection, std::vector<uint16_t>& out) {
      CHECK(DifferentKeys(width, count, selection, groups.data(), rows, {stored.data(), stored_valid.data()}, out.data()) == expected.size());
      CHECK(std::equal(expected.begin(), expected.end(), out.begin()));
    };
    check(nullptr, other);
    check(all.data(), all);
    // Every row as a group of its own.
    std::iota(all.begin(), all.end(), 0);
    CHECK(AppendKeys(width, count - 1, all.data() + 1, rows, stored, stored_valid) == size_t(count));
    CHECK(std::equal(keys.begin(), keys.end(), stored.begin(), stored.end()));
    CHECK(std::equal(valid.begin(), valid.end(), stored_valid.begin(), stored_valid.end()));
    const std::vector<uint32_t> own(all.begin(), all.end());
    CHECK(DifferentKeys(width, count, nullptr, own.data(), rows, {stored.data(), stored_valid.data()}, other.data()) == 0);
  }
}

void EarlyFilterBitmapAndSlots() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  SwissTable table(&resource);
  swiss_util::TempVectorStack scratch(&resource, 64 * 1024);
  Keys keys(&resource);
  const std::array<Key, 3> values{7, {}, 0};
  const std::array<uint32_t, 3> inserted{1u << 25, 2u << 25, 3u << 25};
  std::array<uint32_t, 3> groups;
  keys.Map(table, scratch, values, inserted, groups);

  // Four full vector groups and one tail from a nonzero input offset.
  const std::array<uint32_t, 4> stamps{1, 2, 13, 3};
  const std::array<uint8_t, 4> expected_slots{0, 1, 3, 2};
  std::array<uint32_t, 34> hashes{};
  std::array<uint8_t, 33> slots{};
  std::array<uint8_t, 5> matches;
  matches.fill(0xff);
  for (std::size_t i = 0; i < slots.size(); ++i) hashes[i + 1] = stamps[i % 4] << 25;
  table.early_filter(slots.size(), hashes.data() + 1, matches.data(), slots.data());
  CHECK((matches == std::array<uint8_t, 5>{0xbb, 0xbb, 0xbb, 0xbb, 0x01}));
  for (std::size_t i = 0; i < slots.size(); ++i) CHECK(slots[i] == expected_slots[i % 4]);
}

int main() {
  RUN(EarlyFilterBitmapAndSlots());
  RUN(BatchesOfNewAndKnownKeys());
  RUN(InsertionStartsWhereTheSearchEnded());
  RUN(KeysDifferInOnePlace());
  for (const bool one_call : {false, true}) {
    Keys::one_call = one_call;
    RUN(DuplicatesNullsAndStampCollisions());
    RUN(MixedRetriesAcrossGrowth());
    RUN(LargerStepsKeepTheGroups());
    RUN(LargerStepsKeepToTheirShare());
    RUN(EqualNewKeysAcrossALargerStep());
    RUN(MixedHomeBlocksAfterOverflow());
    RUN(OverflowWrapAndCompactIdGrowth());
    RUN(AllocationAndCallbackFailuresUnwind());
  }
}
