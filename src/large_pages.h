// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <type_traits>
#if defined(__linux__) && (defined(__x86_64__) || defined(__aarch64__))
#include <sys/mman.h>
#if defined(MADV_HUGEPAGE)
#define QUIXOTE_LINUX_LARGE_PAGES 1
#endif
#endif

// A program can ask Linux for pages of 2 MiB. If no free block of that size is left, Linux by default
// stops the thread that touches the memory and moves other pages until there is one. That can take a
// hundred times as long as filling the memory in pages of 4 KiB.
namespace quixote::detail {
inline constexpr uint64_t kLargePage = uint64_t{2} << 20;
inline constexpr uint64_t kLargePagesFrom = 16 * kLargePage;  // Smaller blocks do not ask.

// The bytes in free blocks of 2 MiB and more on a NUMA node, from the text of /proc/buddyinfo. A line
// of it has the free blocks of 4 KiB in a zone, then those of 8 KiB, and so on:
//   Node 0, zone   Normal   6954   3113    631    355    187     48     43     16      4      5      2
// Without the low zones that devices need. Linux gives their last few GB to nobody else, so on a large machine
// they look free and are not. Nothing if the text has no line for the node.
inline std::optional<uint64_t> FreeInLargeBlocks(std::string_view buddyinfo, unsigned node) {
  constexpr unsigned kLargeOrder = 9;
  std::optional<uint64_t> bytes;
  while (!buddyinfo.empty()) {
    auto line = buddyinfo.substr(0, buddyinfo.find('\n'));
    buddyinfo.remove_prefix(std::min(line.size() + 1, buddyinfo.size()));
    const auto word = [&] {
      line.remove_prefix(std::min(line.find_first_not_of(' '), line.size()));
      const auto found = line.substr(0, line.find(' '));
      line.remove_prefix(found.size());
      return found;
    };
    const auto number = [&]() -> std::optional<uint64_t> {
      auto text = word();
      if (text.ends_with(',')) text.remove_suffix(1);
      uint64_t value = 0;
      const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
      if (error != std::errc{} || end != text.data() + text.size()) return {};
      return value;
    };
    if (word() != "Node" || number() != node || word() != "zone") continue;
    const bool low = word().starts_with("DMA");
    for (unsigned order = 0; const auto blocks = number(); ++order)
      if (order >= kLargeOrder) bytes = bytes.value_or(0) + (low ? 0 : *blocks << (order + 12));
  }
  return bytes;
}

// Streaming parser for the `high` watermark (in bytes) of `Node <node>, zone Normal` in /proc/zoneinfo.
class ZoneNormalHighParser {
 public:
  explicit ZoneNormalHighParser(unsigned node, uint64_t page_bytes = 4096) noexcept
      : node_(node), page_bytes_(page_bytes) {}
  // Feeds one line (without trailing '\n'). Returns true once the target watermark is found.
  bool FeedLine(std::string_view line) noexcept {
    if (result_) return true;
    const auto word = [&] {
      line.remove_prefix(std::min(line.find_first_not_of(" \t"), line.size()));
      const auto found = line.substr(0, line.find_first_of(" \t\r"));
      line.remove_prefix(found.size());
      return found;
    };
    const auto number = [&]() -> std::optional<uint64_t> {
      auto text = word();
      if (text.ends_with(',')) text.remove_suffix(1);
      uint64_t value = 0;
      const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
      if (error != std::errc{} || end != text.data() + text.size()) return {};
      return value;
    };
    const auto first = word();
    if (first == "Node") {
      in_target_ = (number() == node_ && word() == "zone" && word() == "Normal");
    } else if (in_target_ && first == "high") {
      if (const auto pages = number()) result_ = *pages * page_bytes_;
      return true;
    }
    return false;
  }
  std::optional<uint64_t> result() const noexcept { return result_; }

 private:
  unsigned node_;
  uint64_t page_bytes_;
  bool in_target_ = false;
  std::optional<uint64_t> result_;
};

// High watermark (in bytes) of the Normal zone on `node`, parsed from /proc/zoneinfo lines.
inline std::optional<uint64_t> ZoneNormalHighWatermark(std::string_view zoneinfo, unsigned node,
                                                       uint64_t page_bytes = 4096) noexcept {
  ZoneNormalHighParser parser(node, page_bytes);
  while (!zoneinfo.empty()) {
    const auto end = zoneinfo.find('\n');
    const auto line = zoneinfo.substr(0, end);
    if (parser.FeedLine(line)) break;
    zoneinfo.remove_prefix(end == zoneinfo.npos ? zoneinfo.size() : end + 1);
  }
  return parser.result();
}

// Whether a system with this in /sys/kernel/mm/transparent_hugepage/enabled gives large pages only to
// those who ask. One with "[always]" gives them to everybody, as long as there are free ones, and
// makes only those wait who ask.
inline bool LargePagesOnRequest(std::string_view enabled) { return enabled.find("[madvise]") != enabled.npos; }

// The large pages that a process has asked for and not given back. Memory leaves the free blocks only when
// somebody touches it, which can be long after it was allocated. So what a process has asked for and not
// touched yet has to fit into the free blocks beside the next block. Another process does not see that. So
// each takes at most half of the free blocks: two that start at the same moment then have enough, and more
// than two can still have to wait.
//
// A child of fork() inherits this as another thread was just changing it. So it has no lock that could stay
// taken and nothing to destroy.
class LargePageAccount {
 public:
  static constexpr std::size_t kMostBlocks = 1024;  // Any further block does not ask.
  // Returns how many of the bytes the block at `data` can ask for if `free` bytes are in free large blocks.
  // That can be only the first part of them, but not less than any block asks for. If not all of it fits,
  // `untouched` tells first how many bytes of another block, given like this one, nobody has touched yet.
  template <class Untouched>
  uint64_t Take(const void* data, uint64_t bytes, uint64_t free, Untouched untouched) noexcept {
    const auto room = free / 2 & ~(kLargePage - 1);
    if (room < std::min(bytes, kLargePagesFrom)) return 0;
    auto asked = asked_.load(std::memory_order_relaxed);
    // One thread looks at a time. Many that ask at once would all get the same answer, and hold each other up.
    if (asked && bytes > room - std::min(room, asked) && !looking_.exchange(true, std::memory_order_acquire)) {
      Recount(bytes, room, untouched);
      looking_.store(false, std::memory_order_release);
      asked = asked_.load(std::memory_order_relaxed);
    }
    uint64_t taken;
    do {
      taken = std::min(bytes, room - std::min(room, asked)) & ~(kLargePage - 1);
      if (taken < std::min(bytes, kLargePagesFrom)) return 0;
    } while (!asked_.compare_exchange_weak(asked, asked + taken, std::memory_order_relaxed));
    for (auto& block : blocks_) {
      const void* none = nullptr;
      if (block.data.load(std::memory_order_relaxed) ||
          !block.data.compare_exchange_strong(none, data, std::memory_order_acquire, std::memory_order_relaxed)) continue;
      block.bytes.store(taken, std::memory_order_relaxed);
      const auto turn = (block.untouched.load(std::memory_order_relaxed) + 1) & kTurns;
      block.untouched.store(taken | turn, std::memory_order_release);
      return taken;
    }
    asked_.fetch_sub(taken, std::memory_order_relaxed);
    return 0;
  }
  // Before the block is freed. Returns for how many bytes it has asked.
  uint64_t GiveBack(const void* data) noexcept {
    for (auto& block : blocks_) {
      if (block.data.load(std::memory_order_relaxed) != data) continue;
      const auto taken = block.bytes.load(std::memory_order_relaxed);
      asked_.fetch_sub(block.untouched.fetch_and(kTurns, std::memory_order_relaxed) & ~kTurns, std::memory_order_relaxed);
      block.data.store(nullptr, std::memory_order_release);
      return taken;
    }
    return 0;
  }
  std::size_t TrackedBlocks() const noexcept {
    std::size_t count = 0;
    for (const auto& block : blocks_) {
      if (block.data.load(std::memory_order_acquire) != nullptr) ++count;
    }
    return count;
  }
  uint64_t TrackedBytes() const noexcept {
    uint64_t total = 0;
    for (const auto& block : blocks_) {
      if (block.data.load(std::memory_order_acquire) != nullptr)
        total += block.bytes.load(std::memory_order_relaxed);
    }
    return total;
  }

 private:
  static constexpr uint64_t kTurns = 4095;
  struct Block {
    std::atomic<const void*> data{nullptr};
    std::atomic<uint64_t> bytes{0};
    // A multiple of 4 KiB. The bits below it are a number that changes with each block that comes here. So a
    // thread that has looked at the last one does not take its result for this one.
    std::atomic<uint64_t> untouched{0};
  };
  // Until `bytes` more fit into the room.
  template <class Untouched>
  void Recount(uint64_t bytes, uint64_t room, Untouched untouched) noexcept {
    for (auto& block : blocks_) {
      if (bytes <= room - std::min(room, asked_.load(std::memory_order_relaxed))) return;
      auto before = block.untouched.load(std::memory_order_acquire);
      const auto* const data = block.data.load(std::memory_order_relaxed);
      if (before <= kTurns || !data) continue;
      const uint64_t left = untouched(data, block.bytes.load(std::memory_order_relaxed));
      const uint64_t now = (left & ~kTurns) | (before & kTurns);
      if (now < before && block.untouched.compare_exchange_strong(before, now, std::memory_order_relaxed))
        asked_.fetch_sub(before - now, std::memory_order_relaxed);
    }
  }
  std::array<Block, kMostBlocks> blocks_;
  std::atomic<uint64_t> asked_{0};  // The sum of the untouched bytes.
  std::atomic<bool> looking_{false};  // A child of fork() may keep it set. It then counts memory in use as untouched.
};
static_assert(std::is_trivially_destructible_v<LargePageAccount>);

// The one of this process. Runtimes share it, as they share the free blocks of the machine.
extern constinit LargePageAccount large_page_account;

// About how many bytes of the large pages, for which the block at `data` has asked, nobody has touched yet.
// It looks at a few places only.
uint64_t UntouchedBytes(const void* data, uint64_t bytes) noexcept;

// Whether this host gives 2 MiB large pages on MADV_HUGEPAGE (4 KiB base pages, 2 MiB huge pages, THP "madvise").
bool LargePagesAvailable() noexcept;
// Requests MADV_HUGEPAGE on up to `bytes` of 2 MiB-aligned memory at `aligned`, bounded by `large_page_account`
// and free large blocks in /proc/buddyinfo. Returns the exact advised length (a multiple of 2 MiB, or 0).
uint64_t RequestLargePages(void* aligned, uint64_t bytes) noexcept;
// Releases the accounting slot for a region returned by RequestLargePages(), and optionally clears VM_HUGEPAGE.
void ReleaseLargePages(void* aligned, bool unadvise = true) noexcept;
}  // namespace quixote::detail
