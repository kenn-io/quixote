// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace quixote::detail {
struct RegexProgram;
std::shared_ptr<const RegexProgram> CompileRegex(std::string_view pattern,
    std::optional<std::string_view> replacement = std::nullopt);

// When available, every result is a slice of the input, even for global replacement.
using RegexViewRewrite = std::string_view (*)(const RegexProgram&, std::string_view);
RegexViewRewrite BorrowedRewrite(const RegexProgram& program);

// One evaluator per batch. The immutable program can be shared by concurrent queries.
class RegexMatcher {
 public:
  RegexMatcher(const RegexProgram& program, std::pmr::memory_resource* resource);
  bool Like(std::string_view text);
  std::string_view Extract(std::string_view text, int group);
  bool Replace(std::string_view text, bool all, size_t limit, std::pmr::string& output);
  bool ReplaceView(std::string_view text, bool all, size_t limit,
                   std::pmr::string& scratch, std::string_view& result);

 private:
  // Holds up to 20 capture positions. Only the program's own are ever set, so do
  // not clear the rest. As bytes, they may be copied unset when a queue grows.
  struct Thread {
    Thread() noexcept {}
    int pc;
    alignas(size_t) std::array<std::byte, 20 * sizeof(size_t)> slots;
  };
  using Queue = std::pmr::vector<Thread>;
  bool Find(std::string_view text, size_t start, bool existence_only);
  void Add(Queue& queue, int pc, const void* slots,
           std::string_view text, size_t pos, size_t nslots);
  void IndexSuffixes(std::string_view text);
  const RegexProgram& program_;
  Queue current_, next_, pending_;
  std::pmr::vector<size_t> seen_;
  size_t generation_ = 0, scanned_ = 0;
  std::array<size_t, 20> match_{};
  std::pmr::vector<uint64_t> checkpoints_;
  std::pmr::memory_resource* resource_;
};
}
