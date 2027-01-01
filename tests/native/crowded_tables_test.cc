// SPDX-License-Identifier: MIT
// A table doubles only when it is nearly full, as long as groups come. Once a join has all its keys, it gives a table with few free places twice
// the room, so that the many rows without a partner do not search through full blocks. Seen in the memory that it takes.
#include <array>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory_resource>
#include <stdexcept>
#include <string>
#include <vector>

#include "check.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "swiss_table.h"

using namespace quixote;
using detail::SwissTable;
namespace swiss_util = detail::swiss_util;

namespace {
class Counted : public std::pmr::memory_resource {
 public:
  uint64_t live = 0;
 private:
  void* do_allocate(size_t bytes, size_t alignment) override { live += bytes; return std::pmr::new_delete_resource()->allocate(bytes, alignment); }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override { live -= bytes; std::pmr::new_delete_resource()->deallocate(p, bytes, alignment); }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
};

// Every number below `keys` is a key. The groups are in the same order.
struct Numbers {
  static uint32_t Hash(uint32_t key) { return key * 2654435761u; }
  static void Equal(int count, const uint16_t* selected, const uint32_t* groups, uint32_t* mismatches, uint16_t* out, void* keys) {
    *mismatches = 0;
    for (int i = 0; i < count; ++i) {
      const auto lane = selected ? selected[i] : static_cast<uint16_t>(i);
      if (groups[lane] != static_cast<const uint32_t*>(keys)[lane]) out[(*mismatches)++] = lane;
    }
  }
  // Calls `each` with up to 1,024 keys from `first` on.
  template <class Each> static void Batches(uint32_t first, uint32_t last, Each each) {
    std::array<uint32_t, SwissTable::kMiniBatchLength> keys, hashes;
    while (first < last) {
      int count = 0;
      for (; count < SwissTable::kMiniBatchLength && first < last; ++count, ++first) hashes[count] = Hash(keys[count] = first);
      each(count, keys.data(), hashes.data());
    }
  }
};

void AFinishedTableGetsRoomOnce() {
  constexpr uint32_t slots = 1 << 14;  // So small a table doubles when three quarters are used.
  for (const auto& [keys, doubles] : std::vector<std::pair<uint32_t, bool>>{{slots / 2, false}, {slots / 8 * 5, false}, {slots / 8 * 5 + 1, true}, {slots / 4 * 3 - 1, true}})
    for (const uint64_t most : {uint64_t{0}, uint64_t{1} << 16, uint64_t{1} << 30}) {  // The next size takes 96 KiB.
      Counted memory, other;
      SwissTable table(&memory);
      swiss_util::TempVectorStack stack(&other, 64 * 1024);
      std::array<uint32_t, SwissTable::kMiniBatchLength> groups;
      Numbers::Batches(0, keys, [&](int count, uint32_t* batch, const uint32_t* hashes) {
        table.map(count, hashes, groups.data(), &stack, Numbers::Equal, [](int, const uint16_t*, void*) {}, batch);
      });
      const auto before = memory.live;
      table.loosen(most);
      const auto added = memory.live - before;
      const bool expected = doubles && most == 1 << 30;
      if (added != (expected ? slots * 3 : 0)) throw std::runtime_error(std::to_string(keys) + " keys, at most " + std::to_string(most) + " bytes: " + std::to_string(added) + " more");
      table.loosen(most);
      CHECK(memory.live - before == added);
      // It still knows its keys, and no others.
      Numbers::Batches(0, 2 * keys, [&](int count, uint32_t* batch, const uint32_t* hashes) {
        std::array<uint8_t, SwissTable::kMiniBatchLength / 8> matches;
        std::array<uint8_t, SwissTable::kMiniBatchLength> places;
        table.early_filter(count, hashes, matches.data(), places.data());
        table.find(count, hashes, matches.data(), places.data(), groups.data(), &stack, Numbers::Equal, batch);
        for (int i = 0; i < count; ++i) CHECK(swiss_util::GetBit(matches.data(), i) == (batch[i] < keys));
      });
    }
}

// As when several threads fill parts of it. Such a table cannot grow later.
void AMergedTableHasRoomFromTheStart() {
  constexpr uint32_t slots = 1 << 17;
  const auto bytes = [](uint32_t keys, uint64_t most) {
    Counted memory;
    SwissTable table(&memory);
    const auto before = memory.live;
    table.init_for_merge(keys, 3, most);
    return memory.live - before;
  };
  for (const uint32_t keys : {slots / 8 * 5, slots / 8 * 5 + 1, slots / 8 * 7 - 1})
    CHECK(bytes(keys, 1 << 30) - bytes(keys, 1 << 19) == (keys > slots / 8 * 5 ? slots * 4 : 0) && bytes(keys, 1 << 19) == bytes(keys, 0));
}

// 113,500 keys fill 87 % of a table, and 75,000 only 57 %. The next size takes 512 KiB more, and without other threads it stands beside the old
// one for a moment. It pays if many rows look something up. With several threads, the rows on the way take up to 160 KiB more or less. So
// there are twice as many keys then, and what shows the larger table is far more than that.
void JoinsGiveTheirTablesRoom() {
  const auto peak = [](Session& session, const std::string& keys, const std::string& rows) {
    const auto result = session.Sql("SELECT count(*) AS n FROM " + rows + " f JOIN " + keys + " d ON f.k = d.k").Collect({.profile = true});
    const auto profile = result.profile();
    for (const auto& op : profile->operators) if (op.name == "HashJoin") return static_cast<int64_t>(op.peak_working_bytes);
    throw std::runtime_error("no join");
  };
  // One thread fills the table of a text one key after the other, and four put it together. Of numbers, each thread has its own part.
  for (const auto& [key, threads] : std::vector<std::pair<std::string, size_t>>{{"i * 1000003", 1}, {"'key ' || i", 1}, {"'key ' || i", 4}})
    for (const bool has_room : {true, false}) {
      const int times = threads > 1 ? 2 : 1;
      const uint64_t limit = (has_room ? uint64_t{512} : uint64_t{12} * times) << 20;
      Session session(MakeTestRuntime({threads, 1, 1 << 30}), limit);
      for (const auto& [name, rows] : std::map<std::string, int>{{"some", 75'000}, {"many", 113'500}, {"few_rows", 200'000}, {"many_rows", 300'000}})
        session.Execute("CREATE TABLE " + name + " AS SELECT " + key + " AS k FROM range(" + std::to_string(times * rows) + ") AS r(i)");
      const auto more = [&](const std::string& keys) { return peak(session, keys, "many_rows") - peak(session, keys, "few_rows"); };
      const auto crowded = more("many"), loose = more("some");
      const int64_t clear = times * 300'000;
      if ((crowded > clear) != has_room || crowded < -clear || std::abs(loose) > clear)
        throw std::runtime_error(key + ", " + std::to_string(threads) + " threads, limit " + std::to_string(limit) + ": " + std::to_string(crowded) + " and " + std::to_string(loose) + " bytes more");
    }
}
}  // namespace

int main() {
  RUN(AFinishedTableGetsRoomOnce());
  RUN(AMergedTableHasRoomFromTheStart());
  RUN(JoinsGiveTheirTablesRoom());
}
