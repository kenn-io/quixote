// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <charconv>
#include <cstdint>
#include <optional>
#include <string_view>

// A program can ask Linux for pages of 2 MiB. If no free block of that size is left, Linux by default
// stops the thread that touches the memory and moves other pages until there is one. That can take a
// hundred times as long as filling the memory in pages of 4 KiB.
namespace quixote::detail {

// The bytes in free blocks of 2 MiB and more on a NUMA node, from the text of /proc/buddyinfo. A line
// of it has the free blocks of 4 KiB in a zone, then those of 8 KiB, and so on:
//   Node 0, zone   Normal   6954   3113    631    355    187     48     43     16      4      5      2
// Nothing if the text has no such line for the node.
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
    word();  // The name of the zone.
    for (unsigned order = 0; const auto blocks = number(); ++order)
      if (order >= kLargeOrder) bytes = bytes.value_or(0) + (*blocks << (order + 12));
  }
  return bytes;
}

// Whether a system with this in /sys/kernel/mm/transparent_hugepage/enabled gives large pages only to
// those who ask. One with "[always]" gives them to everybody, as long as there are free ones, and
// makes only those wait who ask.
inline bool LargePagesOnRequest(std::string_view enabled) { return enabled.find("[madvise]") != enabled.npos; }

// Divides the free large blocks among those who ask for them. Memory leaves the free blocks only when
// somebody touches it, which can be long after it was allocated. So this remembers what it has
// promised lately, and forgets half of that every two seconds.
class LargePageRoom {
 public:
  // Returns how many of the MiB can be promised if `free_mib` are in free large blocks now. That can
  // be only a part of them. `now_ms` never goes back.
  uint64_t Take(uint64_t mib, uint64_t free_mib, uint64_t now_ms) noexcept {
    // Other programs need some too, and the kernel cannot use the last ones for everything.
    const auto room = free_mib / 4 * 3;
    const auto now = static_cast<uint32_t>(now_ms / kTick);
    auto old = promised_.load(std::memory_order_relaxed);
    for (;;) {
      auto since = static_cast<uint32_t>(old >> 32);
      auto promised = old & UINT32_MAX;
      if (const auto halves = now > since ? (now - since) / kTicks : 0) {
        promised >>= std::min(halves, 31u);
        since = now;
      }
      const auto taken = std::min({mib, room > promised ? room - promised : 0, UINT32_MAX - promised});
      if (!taken) return 0;
      if (promised_.compare_exchange_weak(old, uint64_t{since} << 32 | (promised + taken), std::memory_order_relaxed))
        return taken;
    }
  }

 private:
  static constexpr uint32_t kTick = 256, kTicks = 8;  // In milliseconds, and those of two seconds.
  std::atomic<uint64_t> promised_{0};                 // The tick of the last halving, and the MiB.
};
}  // namespace quixote::detail
