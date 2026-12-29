// SPDX-License-Identifier: MIT
// A stage hands its batches to the next one through a ring, which gets its memory with the second batch. If there is
// none, the query fails. But another context can come with a batch before that is known.
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"

#include <cstdlib>
#include <iostream>
#include <new>

namespace {
int allocations_left = -1;  // Before one fails. None does if this is negative.
}
void* operator new(std::size_t bytes) {
  if (allocations_left >= 0 && allocations_left-- == 0) throw std::bad_alloc();
  if (void* data = std::malloc(bytes ? bytes : 1)) return data;
  throw std::bad_alloc();
}
void operator delete(void* data) noexcept { std::free(data); }
void operator delete(void* data, std::size_t) noexcept { std::free(data); }

using namespace quixote;
using namespace quixote::detail;

namespace {
const Schema kSchema{{{"n", Type::Int64, false, {}}}, {}};
Batch One(int64_t n) { return FixtureBatch(kSchema, {{n}}); }

// Pushes three batches. An allocation of the second push fails, the one after `before` others. Returns whether there was
// such a one.
bool Run(int before) {
  OutputState output;
  output.max_buffered = 3;
  output.PushBatch(One(1), 10);
  auto second = One(2);
  bool failed = false;
  allocations_left = before;
  try {
    output.PushBatch(std::move(second), 20);
  } catch (const std::bad_alloc&) {
    failed = true;
  }
  allocations_left = -1;
  output.PushBatch(One(3), 30);
  std::vector<uint64_t> ordinals;
  uint64_t ordinal = 0;
  while (output.TakeBatch(nullptr, &ordinal)) ordinals.push_back(ordinal);
  CHECK(ordinals == (failed ? std::vector<uint64_t>{10, 30} : std::vector<uint64_t>{10, 20, 30}));
  return failed;
}

void ABatchComesAfterAFailedOne() {
  int before = 0;
  while (Run(before)) ++before;
  CHECK(before > 0);  // Something did fail.
}
}  // namespace

int main() {
  try {
    ABatchComesAfterAFailedOne();
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
  return 0;
}
