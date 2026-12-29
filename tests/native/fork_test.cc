// SPDX-License-Identifier: MIT
// A child process whose parent was forked while another thread ran the first statement of the process. That thread is not there
// in the child, so whatever the engine keeps for the whole process must not wait for it.
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <iostream>
#include <latch>
#include <stdexcept>
#include <string>
#include <thread>

#include "check.h"
#include "chosen_order.h"
#include "failing_new.h"
#include "quixote/sql.h"
#include "stack_guard.h"

using namespace quixote;

namespace {
// A fork is far slower with a sanitizer. Most of what is made once for a process takes more allocations than that.
constexpr int kStep = detail::kFrameScale > 1 ? 20 : 1;

// Plans and runs on this thread alone, so that it makes all allocations. With so much memory for each thread, a grouping also asks for
// the sizes of the caches.
void RunStatement() {
  auto [runtime, order] = ChosenOrder::Make({1, 1, 128 << 20});
  Session session(runtime, 64 << 20);
  auto stream = session.Sql("SELECT s, max(DATE '2020-01-31' + INTERVAL '1 month 2 days') AS d, count(*) AS n FROM (VALUES ('a', 1), ('b', 2)) AS v(s, i) "
                            "WHERE i < 3e0 GROUP BY s").Stream();
  if (order->TakeAll(stream) != 2) throw std::runtime_error("not two rows");
}

struct Place {
  int left = 0;           // How many allocations come before it.
  std::latch reached{1};  // Or the statement has ended.
};

enum Outcome { kGood, kEnded, kStuck };

// In a process that has not run any statement yet.
Outcome ForkAtAllocation(int number) {
  static Place place;
  place.left = number;
  std::atomic<bool> ended{false};
  std::thread([&] {
    CallBeforeNew([](void*) {
      if (place.left--) return false;
      place.reached.count_down();
      for (;;) pause();
    }, nullptr);
    RunStatement();
    ended = true;
    place.reached.count_down();
  }).detach();
  place.reached.wait();
  if (ended) return kEnded;
  const auto child = fork();
  if (child == 0) {
    alarm(10);  // Only one that waits for ever gets there.
    RunStatement();
    _exit(0);
  }
  int status = 1;
  while (waitpid(child, &status, 0) != child) {}
  return status ? kStuck : kGood;
}
}  // namespace

int main() {
  int number = 0;
  for (int outcome = kGood; outcome != kEnded; number += kStep) {
    const auto process = fork();
    if (process == 0) _exit(ForkAtAllocation(number));
    int status = 0;
    while (waitpid(process, &status, 0) != process) {}
    outcome = WIFEXITED(status) ? WEXITSTATUS(status) : kStuck;
    if (outcome == kStuck) {
      std::cerr << "After a fork at allocation " << number << " of the first statement, the child did not end its own\n";
      return 1;
    }
  }
  std::cout << number / kStep << " forks\n";
  CHECK(number > 100);
}
