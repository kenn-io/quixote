// SPDX-License-Identifier: MIT
#include "first_touch.h"
#include "check.h"
#include <algorithm>
#include <thread>
#include <vector>

using quixote::detail::FirstTouch;

namespace {
std::vector<size_t> Offsets(size_t step, size_t bytes) {
  std::vector<size_t> offsets;
  FirstTouch::ForPages(step, bytes, [&](size_t offset) { offsets.push_back(offset); });
  return offsets;
}

void TouchesEachPage() {
  CHECK(FirstTouch::Steps(1) == 2);
  CHECK(Offsets(0, 1) == std::vector<size_t>{0});
  CHECK(Offsets(1, 1).empty());

  // One byte more than 4 MiB: a page in each of three large ones, then what is left of each block from the end.
  constexpr size_t kBytes = (size_t{4} << 20) + 1;
  CHECK(FirstTouch::Steps(kBytes) == 3 + 65);
  CHECK(Offsets(0, kBytes) == std::vector<size_t>{0});
  CHECK(Offsets(1, kBytes) == std::vector<size_t>{2097152});
  CHECK(Offsets(2, kBytes) == std::vector<size_t>{4194304});
  CHECK(Offsets(3, kBytes).empty());  // The last block has only the page of the last byte.
  CHECK(Offsets(4, kBytes).front() == 4194304 - 65536);
  CHECK(Offsets(67, kBytes).front() == 4096);
  std::vector<int> visits(1025);
  for (size_t step = 0; step < 68; ++step)
    for (const auto offset : Offsets(step, kBytes)) {
      CHECK(offset % 4096 == 0);
      ++visits.at(offset / 4096);
    }
  CHECK(std::ranges::all_of(visits, [](int count) { return count == 1; }));
}

void KeepsTheValues() {
  std::vector<uint32_t> values(40000, 7);
  FirstTouch touch;
  touch.Share(values, [] { return false; });
  CHECK(std::ranges::all_of(values, [](uint32_t value) { return value == 7; }));
}

// A query that is cancelled does not go through the rest of a large array.
void Stops() {
  std::vector<uint32_t> values(200000);  // 1 large page and 13 blocks.
  FirstTouch touch;
  int asked = 0;
  touch.Share(values, [&] { return ++asked == 3; });
  CHECK(asked == 3);
}

// Each thread writes its share of the values, which lie all over the array, while others may still touch it.
void KeepsWhatThreadsWrite() {
  constexpr uint32_t kValues = 100000, kThreads = 4;
  std::vector<uint32_t> memory(kValues + 2, 7);
  const std::span values(memory.data() + 1, kValues);
  FirstTouch touch;
  std::vector<std::jthread> threads;
  for (uint32_t thread = 0; thread < kThreads; ++thread)
    threads.emplace_back([&, thread] {
      touch.Share(values, [] { return false; });
      for (uint32_t i = kValues; i-- > 0;)
        if (i % 8 == thread) std::atomic_ref(values[i]).store(i, std::memory_order_relaxed);
    });
  threads.clear();
  for (uint32_t i = 0; i < kValues; ++i) CHECK(values[i] == (i % 8 < kThreads ? i : 7));
  CHECK(memory.front() == 7 && memory.back() == 7);

  FirstTouch none;
  none.Share({}, [] { return false; });
}
}  // namespace

int main() {
  TouchesEachPage();
  KeepsTheValues();
  Stops();
  KeepsWhatThreadsWrite();
}
