// SPDX-License-Identifier: MIT
#include "group_index.h"
#include "memory.h"
#include "check.h"
#include <algorithm>
#include <array>
#include <iostream>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

void CollisionsGrowthAndReuse() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  BudgetResource resource(budget);
  for (const bool mixed_tags : {false, true}) {
    GroupIndex index(&resource);
    std::vector<uint64_t> hashes;
    // Identical hashes force exact equality, overflow across control groups,
    // and wrap from the final group to the first after growth.
    for (uint32_t id = 0; id < 2000; ++id) {
      const uint64_t hash = mixed_tags ? (uint64_t(id % 128) << 57) | (id % 7) : UINT64_MAX;
      if (index.NeedsGrowth(hashes.size() + 1)) index.Grow(hashes);
      const auto found = index.Find(hash, [id](uint32_t candidate) { return candidate == id; });
      CHECK(found.id == GroupIndex::missing);
      hashes.push_back(hash);
      index.Insert(found.slot, hash, id);
    }
    for (uint32_t id = 2000; id-- > 0;) {
      CHECK(index.Find(hashes[id], [id](uint32_t candidate) { return candidate == id; }).id == id);
    }
    CHECK(index.Find(UINT64_MAX, [](uint32_t) { return false; }).id == GroupIndex::missing);
    index.Reset();
    CHECK(index.NeedsGrowth(1));
    index.Grow({});
    auto found = index.Find(0, [](uint32_t) { return false; });
    index.Insert(found.slot, 0, 0);
    CHECK(index.Find(0, [](uint32_t id) { return id == 0; }).id == 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void FailedGrowthKeepsEntries() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget);
  {
    GroupIndex index(&resource);
    index.Grow({}); // Replacement controls fit; replacement IDs must fail.
    auto found = index.Find(17, [](uint32_t) { return false; });
    index.Insert(found.slot, 17, 0);
    bool failed = false;
    try { const uint64_t hash = 17; index.Grow({&hash, 1}); }
    catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
    CHECK(failed);
    CHECK(index.Find(17, [](uint32_t id) { return id == 0; }).id == 0);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
}

void ControlMasksAndBoundedLoads() {
  const auto page = sysconf(_SC_PAGESIZE);
  CHECK(page >= 16);
  auto* memory = static_cast<uint8_t*>(mmap(nullptr, page * 2,
      PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
  CHECK(memory != MAP_FAILED);
  CHECK(mprotect(memory + page, page, PROT_NONE) == 0);
  // The final group ends exactly at an inaccessible page. Other offsets check
  // unaligned loads without granting padding to the implementation.
  for (unsigned offset = 0; offset < 16; ++offset) {
    auto* control = memory + page - 16 - offset;
    for (unsigned tag = 0; tag < 128; ++tag) {
      for (unsigned lane = 0; lane < 16; ++lane) {
        for (unsigned empty = 0; empty < 16; ++empty) {
          std::fill_n(control, 16, (tag + 1) % 128);
          control[lane] = tag;
          control[empty] = 0x80;
          const auto scalar = MatchGroupControlScalar(control, tag);
          const auto native = MatchGroupControl(control, tag);
          CHECK(scalar.matches == (empty == lane ? 0 : 1u << lane));
          CHECK(scalar.empty == (1u << empty));
          CHECK(native.matches == scalar.matches && native.empty == scalar.empty);
        }
      }
    }
  }
  CHECK(munmap(memory, page * 2) == 0);
  std::array<uint8_t, 16> control;
  for (unsigned pattern = 0; pattern < 65536; ++pattern) {
    for (unsigned lane = 0; lane < 16; ++lane)
      control[lane] = pattern & (1u << lane) ? 127 : 0x80;
    const auto mask = MatchGroupControl(control.data(), 127);
    CHECK(mask.matches == pattern && mask.empty == uint16_t(~pattern));
  }
}

void HomeHitsAvoidPayloadScan() {
  GroupIndex index(std::pmr::new_delete_resource());
  index.Grow({});
  std::vector<uint64_t> hashes;
  for (uint32_t id = 0; id < 16; ++id) {
    const auto found = index.Find(id, [](uint32_t) { return false; });
    hashes.push_back(id);
    index.Insert(found.slot, id, id);
  }
  for (uint32_t id = 0; id < 16; ++id) {
    unsigned comparisons = 0;
    CHECK(index.Find(id, [&](uint32_t candidate) {
      ++comparisons;
      return candidate == id;
    }).id == id);
    CHECK(comparisons == 1);
  }
}

int main() {
  try { CollisionsGrowthAndReuse(); FailedGrowthKeepsEntries(); ControlMasksAndBoundedLoads();
        HomeHitsAvoidPayloadScan(); }
  catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
