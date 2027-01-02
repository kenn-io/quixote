// SPDX-License-Identifier: MIT
// A test that is stuck ends, and one that waits for a processor does not.
#include <atomic>
#include <chrono>
#include <optional>
#include <semaphore>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "end_if_stuck.h"

namespace {
using namespace std::chrono_literals;
using Threads = std::vector<ThreadState>;

void CountsOnlyLooksAtWhichNothingMoves() {
  const Threads waiting{{1, 10, false}, {2, 20, false}};
  QuietLooks looks;
  CHECK(looks.Look(waiting) == 0);  // Nobody knows what was before.
  CHECK(looks.Look(waiting) == 1 && looks.Look(waiting) == 2);
  CHECK(looks.Look(Threads{{1, 10, false}, {2, 21, false}}) == 0);  // It ran, and waits again.
  CHECK(looks.Look(Threads{{1, 10, false}, {2, 21, false}}) == 1);
  CHECK(looks.Look(Threads{{1, 10, false}}) == 0);  // One has ended,
  CHECK(looks.Look(waiting) == 0);                  // and one has begun.
  CHECK(looks.Look({}) == 0 && looks.Look({}) == 0);  // The system does not say.
  CHECK(looks.Look(waiting) == 0 && looks.Look(waiting) == 1);
  // It never gets a processor, for as long as one looks.
  for (int i = 0; i < 1'000; ++i) CHECK(looks.Look(Threads{{1, 10, false}, {2, 20, true}}) == 0);
}

#if defined(__linux__) || defined(__APPLE__) || defined(_WIN32)
bool OneWants() {
  const auto threads = OtherThreads();
  CHECK(threads && !threads->empty());
  return std::ranges::any_of(*threads, &ThreadState::wants);
}

void SeesWhetherAThreadWantsToRun() {
  std::binary_semaphore go_on(0);
  std::thread waits([&] { go_on.acquire(); });
  while (OneWants()) std::this_thread::yield();  // Until it waits.
  go_on.release();
  waits.join();

  std::atomic<bool> begun = false, stop = false;
  std::thread runs([&] {
    begun = true;
    while (!stop) {}
  });
  while (!begun) std::this_thread::yield();
  for (int i = 0; i < 200; ++i) CHECK(OneWants());
  stop = true;
  runs.join();
}

// Two threads wait for each other. Only the watch can help them.
void EndsWhatIsStuck() {
  std::binary_semaphore first(0), second(0);
  std::optional<std::string> why;
  {
    std::thread other([&] {
      first.acquire();
      second.release();
    });
    const EndIfStuck watch({.between = 1ms, .looks = 20, .processor = 1h}, [&](const std::string& text) {
      why = text;
      first.release();
    });
    second.acquire();
    other.join();
  }
  CHECK(why && why->starts_with("This test is stuck"));
}

void EndsWhatRunsOnAndOn() {
  std::atomic<bool> stop = false;
  std::optional<std::string> why;
  {
    const EndIfStuck watch({.between = 1ms, .processor = 50ms}, [&](const std::string& text) {
      why = text;
      stop = true;
    });
    while (!stop) {}
  }
  CHECK(why && why->starts_with("This test does not come to an end"));
}

// Most of the time each of the two waits, but never both.
void LeavesAloneWhatGoesOn() {
  std::atomic<bool> stop = false;
  bool last = false;  // Belongs to whoever has the turn, so that nobody leaves while the other one waits for it.
  std::binary_semaphore there(0), back(0);
  std::thread one([&] {
    while (true) {
      const bool ends = last = stop;
      there.release();
      if (ends) return;
      back.acquire();
    }
  });
  std::thread other([&] {
    while (true) {
      there.acquire();
      if (last) return;
      back.release();
    }
  });
  QuietLooks looks;
  // A look asks one thread after the other. So the second one can already wait again, and the first one still. The next look sees that.
  for (int i = 0; i < 300; ++i) CHECK(looks.Look(OtherThreads()) <= 1);
  stop = true;
  one.join();
  other.join();
}
#endif

#if defined(_WIN32)
}  // namespace
// A name that other files could know, see WindowsStacks().
__declspec(noinline) void WaitsInThisFunction(std::binary_semaphore& go_on) {
  go_on.acquire();
  std::atomic_signal_fence(std::memory_order_seq_cst);  // Otherwise this could be a jump, which leaves no frame.
}
namespace {
void SaysWhereAThreadWaits() {
  std::binary_semaphore go_on(0);
  std::thread waits([&] { WaitsInThisFunction(go_on); });
  std::string stacks;
  // At first it can wait for something else, on its way there.
  for (int looks = 0; stacks.find("WaitsInThisFunction") == stacks.npos; ++looks) {
    if (looks == 100) throw std::runtime_error("not where it should be:\n" + stacks);
    while (OneWants()) std::this_thread::yield();
    stacks = WindowsStacks();
  }
  go_on.release();
  waits.join();
}
#endif
}  // namespace

int main() {
  CountsOnlyLooksAtWhichNothingMoves();
#if defined(__linux__) || defined(__APPLE__) || defined(_WIN32)
  SeesWhetherAThreadWantsToRun();
  EndsWhatIsStuck();
  EndsWhatRunsOnAndOn();
  LeavesAloneWhatGoesOn();
#endif
#if defined(_WIN32)
  SaysWhereAThreadWaits();
#endif
}
