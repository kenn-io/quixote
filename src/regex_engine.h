// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace quixote::detail {
struct RegexProgram;
// Where the rest of a text only has to be free of one ASCII character, a look at whole blocks takes over after the first
// `decoded_first` characters that are not ASCII. Tests let it begin at once.
std::shared_ptr<const RegexProgram> CompileRegex(std::string_view pattern,
    std::optional<std::string_view> replacement = std::nullopt, int decoded_first = 4);

// A pattern that is only text, perhaps bound to the beginning or the end of the input. None of the
// operations on text needs both, so that is not one.
struct PlainPattern { std::string text; bool begin = false, end = false; };
std::optional<PlainPattern> AsPlainText(const RegexProgram& program);

// A LIKE pattern as a regular expression for the whole text. `escape` takes the meaning from the character behind it, or is '\0'.
std::string LikeToRegex(std::string_view pattern, char escape, bool ignore_case);

// What every text with a match begins with, such as "ab" for ^abc*. It can be empty. `whole`: a match is this text and nothing else.
struct MatchBeginning { std::string text; bool whole = false; };
const MatchBeginning& BeginningOf(const RegexProgram& program);

// When available, every result is a slice of the input, even for global replacement.
using RegexViewRewrite = std::string_view (*)(const RegexProgram&, std::string_view);
RegexViewRewrite BorrowedRewrite(const RegexProgram& program);

// Tells whether a text has a match, with one step for each character. A state is the set of instructions that
// wait for the next character. States and the steps between them are added when a text first needs them.
//
// All threads of a query share a table. The steps have a fixed place and go from unknown to known once, so
// reading them needs no lock. Whoever needs a new one adds it under a lock, but nobody waits for that.
class RegexStates {
 public:
  // What one matcher has seen of Skip.
  struct Skipping { size_t calls = 0, bytes = 0; bool useful = true; };
  RegexStates(const RegexProgram& program, std::pmr::memory_resource* resource);
  // The size of the steps. The states take more, up to the limit of the resource.
  static size_t Bytes(const RegexProgram& program);
  // Nothing if the text needs a step that cannot be added now.
  std::optional<bool> Matches(std::string_view text, Skipping& skipping);
  // No further step will be added.
  bool full() const { return full_.load(std::memory_order_relaxed); }

 private:
  using Set = std::pmr::vector<int>;
  // Steps to no state. Other values say where the steps of a state begin in `steps_`.
  static constexpr uint32_t kUnknown = 0, kDead = 1, kMatch = 2, kFirst = 3;
  // What the next character says about the place before it: whether the text or a line ends there, or a word begins or ends.
  struct Ahead { bool end, line_end, word_boundary; };
  void Close(int pc, bool begin, bool line_begin, std::optional<Ahead> ahead, Set& set);
  uint32_t Intern(Set& set);
  uint32_t Step(uint32_t state, uint32_t symbol_class);
  uint32_t AddStep(uint32_t state, uint32_t symbol_class);
  // The next place where a match can begin, or npos. Only without anchors for a beginning.
  size_t Skip(std::string_view text, size_t pos) const;
  const RegexProgram& program_;
  uint32_t width_, initial_ = kUnknown;
  bool can_skip_ = false;  // Where nothing has matched yet, the state is kFirst, and Skip can help.
  // By state and class of the character. Two more classes are the end of the text, and a byte that is not
  // ASCII. The steps of the latter stay unknown, because the class depends on the whole character.
  std::pmr::vector<std::atomic<uint32_t>> steps_;
  std::atomic<bool> full_{false};

  std::mutex adding_;  // For all that follows.
  bool matched_ = false;
  size_t used_ = 0, generation_ = 0, work_ = 0;
  std::pmr::map<Set, uint32_t> states_;
  std::pmr::vector<const Set*> sets_;
  Set waiting_, next_, stack_;
  std::pmr::vector<size_t> seen_;
};

class QueryBudget;

// The table for one pattern in one query.
class RegexTable {
 public:
  RegexTable(std::shared_ptr<const RegexProgram> program, std::shared_ptr<QueryBudget> budget);
  ~RegexTable();
  // The table, or null while the query has seen little text or if there is no room for one. Counts `bytes`.
  RegexStates* Get(size_t bytes);

 private:
  friend class RegexTables;
  std::shared_ptr<const RegexProgram> program_;
  std::shared_ptr<QueryBudget> budget_;
  std::unique_ptr<std::pmr::memory_resource> allowance_;
  std::atomic<size_t> searched_{0};
  std::atomic<bool> tried_{false};
  std::atomic<RegexStates*> states_{nullptr};
  RegexTable* next_ = nullptr;
};

// The tables of a query. Threads look for one at once, but only add some.
class RegexTables {
 public:
  RegexTables() = default;
  RegexTables(const RegexTables&) = delete;
  RegexTables& operator=(const RegexTables&) = delete;
  ~RegexTables() { Clear(); }
  // Null if the pattern has too many classes of characters for a table.
  RegexTable* Find(const std::shared_ptr<const RegexProgram>& program, const std::shared_ptr<QueryBudget>& budget);
  // When no thread uses them any more.
  void Clear() noexcept;

 private:
  std::atomic<RegexTable*> first_{nullptr};
};

// One evaluator per batch. The immutable program can be shared by concurrent queries.
class RegexMatcher {
 public:
  RegexMatcher(const RegexProgram& program, std::pmr::memory_resource* resource, RegexTable* table = nullptr);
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
  RegexTable* table_;
  RegexStates* states_ = nullptr;
  RegexStates::Skipping skipping_;
  int misses_ = 0;
  size_t answered_ = 0, refused_ = 0;
  std::pmr::vector<uint64_t> checkpoints_;
  std::pmr::memory_resource* resource_;
};
}
