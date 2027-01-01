// SPDX-License-Identifier: MIT
#include "partitioned_keys.h"
#include "check.h"
#include "memory.h"
#include <array>
#include <functional>
#include <map>
#include <random>
#include <thread>

using namespace quixote;
using namespace quixote::detail;

struct Scratch {
  explicit Scratch(std::pmr::memory_resource* r) : workspace(r, 64 * 1024) {}
  swiss_util::TempVectorStack workspace;
  std::array<uint32_t, 1024> hashes, groups;
  std::array<uint8_t, 1024> slots;
  std::array<uint8_t, 128> matches;
  std::array<uint16_t, 1024> absent;
};

// Builds the table for `keys` in ranges of `range` rows and 2^bits parts, on several threads. Each key then has to
// lead to all of its rows, in their order, and no other key to any.
void Check(const std::vector<int>& keys, const std::function<uint32_t(int)>& hash, size_t range, int bits, bool links = true) {
  constexpr uint32_t none = PartitionedKeys::kNone;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
  BudgetResource resource(budget);
  {
    SwissTable table(&resource);
    RawArray<Chain> chains(&resource);
    PartitionedKeys work(&resource);
    std::vector<uint32_t> ends, next(keys.size(), none);
    for (size_t end = range; end < keys.size(); end += range) ends.push_back(end);
    ends.push_back(keys.size());
    work.Begin(ends, bits);
    const auto each = [](size_t tasks, const std::function<void(size_t)>& run) {
      std::atomic<size_t> task = 0;
      std::vector<std::jthread> threads;
      for (int i = 0; i < 4; ++i)
        threads.emplace_back([&] { for (size_t t; (t = task++) < tasks;) run(t); });
    };
    each(work.ranges(), [&](size_t r) {
      std::vector<uint32_t> hashes;
      for (size_t row = r ? ends[r - 1] : 0; row < ends[r]; ++row) hashes.push_back(keys[row] < 0 ? 0 : hash(keys[row]));
      work.Sort(r, hashes);
    });
    each(work.parts(), [&](size_t part) {
      Scratch scratch(&resource);
      work.Build(part, scratch, links ? next.data() : nullptr, [&](uint32_t a, uint32_t b) { return keys[a] == keys[b]; },
                 [] { return false; });
    });
    work.BeginMerge(table, chains, 0);
    each(work.parts(), [&](size_t part) { work.Merge(part, table, chains); });
    work.FinishMerge(table);

    std::map<int, std::vector<uint32_t>> rows;
    for (uint32_t row = 0; row < keys.size(); ++row)
      if (keys[row] >= 0) rows[keys[row]].push_back(row);
    CHECK(chains.size() == rows.size() && table.num_inserted() == rows.size());
    Scratch s(&resource);
    const auto equal = [&](int n, const uint16_t* selection, const uint32_t* groups, uint32_t* mismatches, uint16_t* out, void* key) {
      *mismatches = 0;
      for (int i = 0; i < n; ++i) {
        const uint16_t lane = selection ? selection[i] : i;
        if (keys[chains[groups[lane]].first] != static_cast<int*>(key)[lane]) out[(*mismatches)++] = lane;
      }
    };
    std::vector<int> wanted;
    for (const auto& [key, _] : rows) wanted.push_back(key);
    for (int key = 1'000'000; key < 1'000'100; ++key) wanted.push_back(key);  // not there
    for (size_t start = 0; start < wanted.size(); start += 1024) {
      const auto n = std::min<size_t>(1024, wanted.size() - start);
      for (size_t i = 0; i < n; ++i) s.hashes[i] = hash(wanted[start + i]);
      table.early_filter(n, s.hashes.data(), s.matches.data(), s.slots.data());
      table.find(n, s.hashes.data(), s.matches.data(), s.slots.data(), s.groups.data(), &s.workspace, equal, &wanted[start]);
      for (size_t i = 0; i < n; ++i) {
        const auto expected = rows.find(wanted[start + i]);
        CHECK(swiss_util::GetBit(s.matches.data(), i) == (expected != rows.end()));
        if (expected == rows.end()) continue;
        std::vector<uint32_t> found{chains[s.groups[i]].first};
        while (links && next[found.back()] != none) found.push_back(next[found.back()]);
        CHECK(links ? found == expected->second : found.front() == expected->second.front());
      }
    }
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

int main() {
  std::mt19937 random(7);
  const auto mixed = [](int key) { return std::max(1u, static_cast<uint32_t>(key) * 2654435761u); };
  std::vector<int> unique(20'000), repeated(20'000), half(20'000);
  for (int i = 0; i < 20'000; ++i) {
    unique[i] = i;
    repeated[i] = static_cast<int>(random() % 300) - 1;  // -1 is a null
    half[i] = i % 2 ? 5 : i;  // one key has half of the rows
  }
  std::shuffle(unique.begin(), unique.end(), random);
  for (const int bits : {1, 3, 6}) {
    for (const auto& keys : {unique, repeated, half}) {
      Check(keys, mixed, 3000, bits);
      Check(keys, mixed, 20'000, bits, false);
    }
    // All keys are in one part, which gets many more than its share of the blocks. In the last part they go on
    // at the first block.
    const std::vector<int> some(unique.begin(), unique.begin() + 3000);
    Check(some, [&](int key) { return mixed(key) >> 7 | 1; }, 500, bits);
    Check(some, [&](int key) { return mixed(key) >> 7 | 0xfe000000u; }, 500, bits);
    // All keys have the same hash.
    const std::vector<int> few(unique.begin(), unique.begin() + 300);
    Check(few, [](int) { return UINT32_MAX; }, 50, bits);
    Check(few, [](int) { return 1u; }, 50, bits);
  }
  Check({-1, -1, -1}, mixed, 2, 2);
  Check({3}, mixed, 1, 1);
}
