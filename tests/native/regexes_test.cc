// SPDX-License-Identifier: MIT
// Regular expressions over texts that are not UTF-8, with little memory, with many threads, and with results that are too
// long. tests/sql_templates/regexes.py compares many patterns with DuckDB.
#include <algorithm>
#include <functional>
#include <random>
#include <regex>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "nested.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "utf8.h"

using namespace quixote;

namespace {
using Texts = std::vector<std::string>;
constexpr uint64_t K = 1 << 10, M = 1 << 20;
const Expr s = Col("s");

Table MakeTable(const Texts& texts, size_t batches = 1) {
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  const auto column = detail::MakeStrings(budget, texts.size(), 4,
                                          [&](size_t row) -> detail::StringValue { return std::string_view(texts[row]); });
  const Schema schema{{{"s", Type::Utf8, true, {}}}, {}};
  return Table::FromBatches(schema, std::vector(batches, detail::MakeBatch(budget, schema, texts.size(), std::span(&column, 1))));
}
Texts Strings(const Table& table) {
  Texts all;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) all.emplace_back(detail::CellAt(Type::Utf8, detail::Columns(batch)[0], row).text);
  return all;
}
Texts Draw(size_t rows, const std::string& letters, const std::function<size_t(size_t)>& length) {
  std::mt19937_64 random(5);
  Texts all(rows);
  for (size_t r = 0; r < rows; ++r) for (size_t i = length(r); i; --i) all[r] += letters[random() % letters.size()];
  return all;
}

struct Engine {
  explicit Engine(size_t threads = 1) : runtime(MakeTestRuntime({threads, 1, 4ULL << 30})), session(runtime, 1 << 30) {}
  ~Engine() noexcept(false) {
    if (!std::uncaught_exceptions()) CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  Table Select(const Table& table, const std::vector<Expr>& columns, std::optional<uint64_t> limit = {}) {
    return session.FromTable(table).Select(columns).Collect({.memory_limit = limit});
  }
  bool Fails(ErrorCode code, const Table& table, const Expr& column, uint64_t limit) {
    try { (void)Select(table, {column}, limit); }
    catch (const EngineError& error) { return error.code() == code; }
    return false;
  }
  std::shared_ptr<Runtime> runtime;
  Session session;
};

void NotUtf8() {
  const std::string field(33, 'a');
  Texts texts;
  for (const std::string bad : {"\x80", "\xc0\x80", "\xed\xa0\x80", "\xc2""a", "\xf4\x90\x80\x80", "\xc1\xbf", "\xdf\x7f", "\xc2\xc0"})
    texts.push_back("id:" + field + bad + ";end");
  texts.push_back("id:ok;\xd0\xb0\xd0\xb0\xd0\xb0\xd0\xb0\xd0\xb0\xd0\xb0\xd0\xb0\xd0\xb0\xd0!" + field);
  for (const std::string bad : {"\xc2", "\xdf", "\xc2\xff", "\xf0\x9f"}) texts.push_back("id:ok;" + field + bad);
  // The first characters of several bytes are decoded one by one, and whole blocks are checked after them.
  for (const std::string start : {"\u00e9\u00e9\u00e9", "\u00e9\u00e9\u00e9\u00e9", "\u00e9\u00e9\u00e9\u00e9\u00e9"})
    for (const std::string bad : {"\x80", "\xc2"}) texts.push_back("id:ok;" + start + bad + field);
  Texts none(texts.size()), same = texts;
  texts.push_back("id:ok;" + field), none.push_back("ok"), same.push_back("ok");
  Engine engine;
  const auto table = MakeTable(texts);
  CHECK(Strings(engine.Select(table, {s.RegexpExtract("^id:([^;]+);.*$", 1)})) == none);
  CHECK(Strings(engine.Select(table, {s.RegexpReplace("^id:([^;]+);.*$", "\\1")})) == same);
  // A character of two bytes that stops early, at the end and before another byte, for a class that has all others.
  CHECK(Strings(engine.Select(MakeTable({"\xc3", "\xc3!", "\u00e9\xc3", "\u00e9"}), {s.RegexpExtract("[^!]+")})) == (Texts{"", "", "\u00e9",
      "\u00e9"}));
}

// Which of the last 15 letters were an a makes a state each. The table of states is full at some point, or, with the small
// limit, there is no memory for more of it. The answers come without it then.
void TooManyStates() {
  auto texts = Draw(3000, "ab", [](size_t) { return 60; });
  std::vector<Cell> want;
  for (size_t r = 0; r < texts.size(); ++r) {
    want.push_back(r % 2 && texts[r][45] == 'a');
    if (r % 2) texts[r] += 'c';
  }
  Engine engine;
  for (const auto limit : {64 * M, 64 * K})
    CHECK(Values(engine.Select(MakeTable(texts), {s.RegexpLike("[ab]*a[ab]{14}c")}, limit)) == want);
}

// A replacement reads a text that the query has computed, and another computed text beside it can use the same memory again. A
// text without a match is handed on as it is. All texts together take several blocks of 1 MiB, or fit into one.
void ComputedTexts() {
  Engine engine(2);
  const auto change = [](std::string text, int (*to)(int)) { for (auto& c : text) c = static_cast<char>(to(c)); return text; };
  for (const size_t length : {0, 1, 7, 8, 40, 256, 3000}) {
    Texts texts, one, all, part;
    for (size_t r = 0; r < (length > 256 ? 700 : 6000); ++r) {
      const auto number = std::to_string(r), pad = std::string(length, 'X');
      texts.push_back(r % 3 ? "HTTP://WWW.HOST-" + number + ".EXAMPLE/" + pad : r % 2 ? "" : "NO-MATCH-" + number + "-" + pad);
      const auto lower = change(texts.back(), std::tolower), beside = "|" + texts.back();
      one.push_back((r % 3 ? "host-" + number + ".example" : lower) + beside);
      std::string dashes;
      for (const char c : lower) dashes += c == 'x' ? "--" : std::string(1, c);
      all.push_back(dashes + beside), part.push_back((r % 3 ? "host-" + number + ".example" : "") + beside);
    }
    const auto table = MakeTable(texts);
    const auto lower = s.Lower(), beside = Lit("|").Concat(s.Lower().Upper());
    const std::string host = R"(^https?://(?:www\.)?([^/]+)/.*$)";
    for (const auto& condition : {std::optional<Expr>(), std::optional(s.ByteLength().Greater(Lit(int64_t{0})))}) {
      const auto rows = [&](Texts want) {
        if (condition) std::erase(want, "|");
        return want;
      };
      const auto run = [&](const Expr& value) {
        auto query = engine.session.FromTable(table);
        if (condition) query = query.Filter(*condition);
        return Strings(query.Select({value}).Collect());
      };
      CHECK(run(lower.RegexpReplace(host, R"(\1)").Concat(beside)) == rows(one));
      CHECK(run(lower.RegexpReplace("x", "--", true).Concat(beside)) == rows(all));
      CHECK(run(lower.RegexpExtract(host, 1).Concat(beside)) == rows(part));
    }
  }
}

// The first text is long enough for the table to pay. The columns after the pattern need most of the memory.
void LeavesMemory() {
  const auto table = MakeTable(Draw(3000, "ab", [](size_t r) { return r ? 60 : 9000; }));
  Engine engine;
  const auto answer = [&](const std::string& pattern, uint64_t limit) {
    std::vector<Expr> columns{s.RegexpLike(pattern).Alias("r")};
    for (int i = 0; i < 8; ++i) columns.push_back(s.Upper().Alias("c" + std::to_string(i)));
    return engine.Select(table, columns, limit);
  };
  uint64_t too_little = 64 * K, enough = 64 * M;
  while (enough - too_little > 4 * K) {
    const auto limit = (too_little + enough) / 2;
    try { (void)answer("no pattern", limit), enough = limit; }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); too_little = limit; }
  }
  // A thirty-second for the table, and a little for the threads of the matcher.
  (void)answer("[ab]*a[ab]{14}b", enough + enough / 32 + 32 * K);
}

void ManyThreads() {
  const auto texts = Draw(500, "abcxK07 ", [](size_t r) { return r % 41; });
  constexpr size_t batches = 60;
  Engine engine(8);
  const auto table = MakeTable(texts, batches);
  for (const std::string pattern : {"[a-c]+x|K$", "[ab]*a[ab]{4}", "[a-cx]+ [07]", "a.*b.*c$"}) {
    const std::regex expected(pattern);
    std::vector<Cell> want;
    for (size_t b = 0; b < batches; ++b) for (const auto& text : texts) want.push_back(std::regex_search(text, expected));
    for (int i = 0; i < 3; ++i)  // Each time fills a table of its own.
      CHECK(Values(engine.session.FromTable(table).Select({s.RegexpLike(pattern)}).Collect({.max_contexts = 8})) == want);
  }
}

void Work() {
  Engine engine;
  const std::string text(32'000, 'a');
  // A matcher that goes back would not end.
  CHECK(Values(engine.Select(MakeTable({std::string(24, 'a'), std::string(25, 'a'), text}),
                             {s.RegexpLike("(a?){25}a{25}")})) == (std::vector<Cell>{0, 1, 1}));
  for (const auto* pattern : {"(a+)+b", "(a|aa)+b"})
    CHECK(Values(engine.Select(MakeTable({text}), {s.RegexpLike(pattern)})) == std::vector<Cell>{0});
  CHECK(Strings(engine.Select(MakeTable({text}), {s.RegexpReplace("a.*z|a", "x", true)})) == Texts{std::string(32'000, 'x')});
  // The result fits, but not hundreds of alternatives at the same time.
  const auto many = s.RegexpLike("(a?){700}b");
  CHECK(engine.Fails(ErrorCode::ResourceLimit, MakeTable({"ab"}), many, 32 * K));
  CHECK(Values(engine.Select(MakeTable({"ab"}), {many})) == std::vector<Cell>{1});
}

void LongResults() {
  Engine engine;
  const std::string text(1 << 16, 'a'), b(1 << 15, 'b');
  const auto two_gib = s.RegexpReplace("a", b, true);
  const auto table = MakeTable({text});
  CHECK(engine.Fails(ErrorCode::Invalid, table, two_gib, 16 * M));
  CHECK(engine.Fails(ErrorCode::ResourceLimit, table, s.RegexpReplace("a", std::string(128, 'b'), true), 4 * M));
  CHECK(Strings(engine.Select(table, {IfElse(Lit(false), two_gib, Lit("ok"))}, 16 * M)) == Texts{"ok"});
  // A condition drops the long rows. They must not disturb the storage that the rows after them use again.
  const Texts texts{std::string(10, 'a'), text, "aa", "aba", text, "", std::string(11, 'a')};
  Texts want;
  for (const auto& one : texts) {
    want.push_back(one.size() < 100 ? "" : "long");
    if (one.size() < 100) for (const char c : one) want.back() += c == 'a' ? b : std::string(1, c);
  }
  CHECK(Strings(engine.Select(MakeTable(texts), {IfElse(s.ByteLength().Less(Lit(int64_t{100})), two_gib, Lit("long"))}, 16 * M)) == want);
}
}  // namespace

int main() {
  RUN(NotUtf8());
  RUN(TooManyStates());
  RUN(ComputedTexts());
  RUN(LeavesMemory());
  RUN(ManyThreads());
  RUN(Work());
  RUN(LongResults());
}
