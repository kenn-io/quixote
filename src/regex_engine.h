// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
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

// A pattern that is only text, perhaps bound to the beginning or the end of the input. None of the
// operations on text needs both, so that is not one.
struct PlainPattern { std::string text; bool begin = false, end = false; };
std::optional<PlainPattern> AsPlainText(const RegexProgram& program);

// When available, every result is a slice of the input, even for global replacement.
using RegexViewRewrite = std::string_view (*)(const RegexProgram&, std::string_view);
RegexViewRewrite BorrowedRewrite(const RegexProgram& program);

// Tells whether a text has a match, with one step for each character. A state is the set of instructions that
// wait for the next character. States and the steps between them are added when a text first needs them.
class RegexStates {
 public:
  RegexStates(const RegexProgram& program, std::pmr::memory_resource* resource);
  // Nothing if the text needs a further state and the table is full.
  std::optional<bool> Matches(std::string_view text);

 private:
  using Set = std::pmr::vector<int>;
  // Steps to no state. Other values say where the steps of a state begin in `steps_`.
  static constexpr uint32_t kUnknown = 0, kDead = 1, kMatch = 2, kFirst = 3;
  void Close(int pc, bool begin, bool line_begin, bool end, bool line_end, bool ahead, Set& set);
  uint32_t Intern(Set& set);
  uint32_t Step(uint32_t state, uint32_t symbol_class);
  // The next place where a match can begin, or npos. Only without anchors for a beginning.
  size_t Skip(std::string_view text, size_t pos) const;
  const RegexProgram& program_;
  uint32_t width_, initial_ = kUnknown;
  // Where nothing has matched yet and Skip can help, the state is kFirst. This is kFirst then, and kMatch otherwise.
  uint32_t pause_ = kMatch;
  size_t skips_ = 0, skipped_ = 0;
  bool matched_ = false;
  size_t generation_ = 0, set_items_ = 0;
  // By state and class of the character. Two more classes are the end of the text, and a byte that is not
  // ASCII. The steps of the latter stay unknown, because the class depends on the whole character.
  std::pmr::vector<uint32_t> steps_;
  std::pmr::map<Set, uint32_t> states_;
  std::pmr::vector<const Set*> sets_;
  Set waiting_, next_, stack_;
  std::pmr::vector<size_t> seen_;
};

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
  // Whether the text has a match, if the table of states can tell.
  std::optional<bool> Exists(std::string_view text);
  bool Find(std::string_view text, size_t start, bool existence_only);
  void Add(Queue& queue, int pc, const void* slots,
           std::string_view text, size_t pos, size_t nslots);
  void IndexSuffixes(std::string_view text);
  const RegexProgram& program_;
  Queue current_, next_, pending_;
  std::pmr::vector<size_t> seen_;
  size_t generation_ = 0, scanned_ = 0;
  std::array<size_t, 20> match_{};
  std::optional<RegexStates> states_;
  size_t searched_ = 0;
  int misses_ = 0;
  size_t answered_ = 0, refused_ = 0;
  std::pmr::vector<uint64_t> checkpoints_;
  std::pmr::memory_resource* resource_;
};
}
