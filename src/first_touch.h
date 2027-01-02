// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>

// The system gives new memory its pages when a thread first writes to them. If many threads write to the same page
// at that moment, each gets an empty page of its own, and the system throws all but one away. 64 threads that went
// through 15 MB in step spent 10 seconds of processor time on that. So the threads first share the pages out: each
// is written to by one thread only, and then all of them write where they like.
namespace quixote::detail {
class FirstTouch {
 public:
  static constexpr size_t kPage = 4096, kBlock = 16 * kPage, kLargePage = 512 * kPage;

  // Every thread calls this before it writes to `values`, and the values stay as they are. No thread waits for the
  // others, which may still be at their last blocks. These are at the start of the array: go through it from the end.
  // Other threads may write already, but only with atomic operations. It ends early once `stop` says so.
  template <class Stop>
  void Share(std::span<uint32_t> values, Stop&& stop) {
    if (values.empty()) return;
    const auto begin = reinterpret_cast<uintptr_t>(values.data()), first = begin & ~uintptr_t{kPage - 1};
    const size_t bytes = begin + values.size_bytes() - first;
    for (size_t step; !stop() && (step = next_.fetch_add(1, std::memory_order_relaxed)) < Steps(bytes);)
      ForPages(step, bytes, [&](size_t offset) {
        // A write for the system in any case, also if it finds something else than zero. It changes nothing, and
        // nothing depends on what it finds, which in new memory can be anything.
        uint32_t zero = 0;
        std::atomic_ref(values[(std::max(first + offset, begin) - begin) / sizeof(uint32_t)])
            .compare_exchange_strong(zero, 0, std::memory_order_relaxed);
      });
  }

  // First one page in each 2 MiB, as the system may give all of these at once. Then the others in blocks, the last
  // block first.
  static constexpr size_t Steps(size_t bytes) noexcept { return Parts(bytes, kLargePage) + Parts(bytes, kBlock); }
  template <class Visit>
  static constexpr void ForPages(size_t step, size_t bytes, Visit&& visit) {
    const auto large = Parts(bytes, kLargePage);
    if (step < large) return visit(step * kLargePage);
    const auto block = (Steps(bytes) - 1 - step) * kBlock;
    for (auto offset = block; offset < std::min(block + kBlock, bytes); offset += kPage)
      if (offset % kLargePage) visit(offset);
  }

 private:
  static constexpr size_t Parts(size_t bytes, size_t part) noexcept { return (bytes + part - 1) / part; }
  std::atomic<size_t> next_{0};
};
}  // namespace quixote::detail
