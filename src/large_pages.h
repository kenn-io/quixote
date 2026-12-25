// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <charconv>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string_view>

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

// Whether a system with this in /sys/kernel/mm/transparent_hugepage/enabled gives large pages only to
// those who ask. One with "[always]" gives them to everybody, as long as there are free ones, and
// makes only those wait who ask.
inline bool LargePagesOnRequest(std::string_view enabled) { return enabled.find("[madvise]") != enabled.npos; }

// The large pages that a runtime has asked for and not given back. Memory leaves the free blocks only when
// somebody touches it, which can be long after it was allocated. So all that a runtime has asked for has to fit
// into the free blocks once more, whether it is touched by now or not. Another process does not see what this
// one has asked for and not touched yet. So each takes at most half of the free blocks: two that start at the
// same moment then have enough, and more than two can still have to wait.
class LargePageAccount {
 public:
  // Returns how many of the bytes the block at `data` can ask for if `free` bytes are in free large blocks.
  // That can be only the first part of them, but not less than any block asks for.
  uint64_t Take(const void* data, uint64_t bytes, uint64_t free) noexcept {
    const auto room = free / 2;
    std::lock_guard lock(mutex_);
    const auto taken = std::min(bytes, room - std::min(room, asked_)) & ~(kLargePage - 1);
    if (taken < std::min(bytes, kLargePagesFrom)) return 0;
    try { blocks_.emplace(data, taken); } catch (...) { return 0; }
    asked_ += taken;
    return taken;
  }
  // Before the block is freed. Returns for how many bytes it has asked.
  uint64_t GiveBack(const void* data) noexcept {
    std::lock_guard lock(mutex_);
    const auto block = blocks_.find(data);
    if (block == blocks_.end()) return 0;
    const auto taken = block->second;
    asked_ -= taken;
    blocks_.erase(block);
    return taken;
  }

 private:
  std::mutex mutex_;  // Taken twice for each block of at least kLargePagesFrom bytes, and for a moment only.
  std::map<const void*, uint64_t> blocks_;
  uint64_t asked_ = 0;
};
}  // namespace quixote::detail
