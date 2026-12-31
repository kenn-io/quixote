// SPDX-License-Identifier: MIT
// The line that a SQL error shows, the place that it names where one statement reads the query of another, and how long the
// texts live that places point to. tests/sql/expressions/places_of_errors.test has the places within one statement.
#include <algorithm>
#include <functional>
#include <initializer_list>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include "check.h"
#include "place.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "sql/ast.h"
#include "sql/types.h"

using namespace quixote;

namespace {
constexpr auto kFails = "invalid cast: a string cannot be converted to int32";
const std::string kNumbers = "SELECT id, CAST(s AS INTEGER) AS n FROM words";  // The cast is at column 12.

std::string ErrorOf(const std::function<void()>& run) {
  try { run(); } catch (const EngineError& error) { return error.what(); }
  return "no error";
}
// Without the line that follows.
std::string FirstLine(const std::string& error) { return error.substr(0, error.find('\n')); }
std::string Error(const Query& query) { return FirstLine(ErrorOf([&] { (void)query.Collect(); })); }
std::string At(int column, const std::string& where = "") {
  return "SQL error at line 1, column " + std::to_string(column) + where + ": " + kFails;
}

struct WithWords {
  Session session{MakeTestRuntime({2, 1, 64 << 20}), 16 << 20};
  WithWords() { (void)session.Execute("CREATE TABLE words AS SELECT * FROM (VALUES (1, '1'), (2, 'two'), (3, '3')) AS v(id, s)"); }
};

void TheLineIsBelowTheMessage() {
  WithWords words;
  const auto error = [&](const std::string& sql) { return ErrorOf([&] { (void)words.session.Execute(sql); }); };
  const auto unknown = [](const std::string& where) { return "SQL error at line " + where + ": unknown column: nope"; };
  // While a statement is parsed, planned and run.
  CHECK(error("SELECT id,, s FROM words") == "SQL error at line 1, column 11: unexpected token in expression: ','\n"
                                             "LINE 1: SELECT id,, s FROM words\n"
                                             "                  ^");
  CHECK(error("SELECT id,\n  nope\nFROM words") == unknown("2, column 3") + "\nLINE 2:   nope\n          ^");
  CHECK(error("SELECT id,\n  CAST(s AS INTEGER) AS n\nFROM words") ==
        std::string("SQL error at line 2, column 3: ") + kFails + "\nLINE 2:   CAST(s AS INTEGER) AS n\n          ^");
  // In a script, the line counts from the start of the script. In a view, from that of its query.
  CHECK(error("SELECT 1;\nSELECT 2;\n SELECT nope") == unknown("3, column 9") + "\nLINE 3:  SELECT nope\n                ^");
  (void)words.session.Execute("CREATE VIEW v AS SELECT id,\n CAST(s AS INTEGER) AS n FROM words");
  CHECK(error("SELECT n FROM v") == std::string("SQL error at line 2, column 2 of view 'v': ") + kFails +
                                        "\nLINE 2:  CAST(s AS INTEGER) AS n FROM words\n         ^");
  // More that is to say about an error goes into its message, and not below the line.
  CHECK(error("WITH RECURSIVE r(l) AS (SELECT NULL UNION ALL SELECT list_contains(l, 1) FROM r)\nSELECT * FROM r") ==
        "SQL error at line 1, column 68: list_contains requires a list. Column 'l' of the recursive query 'r' starts as a NULL "
        "without a type. If this is about it, write for example CAST(NULL AS TIMESTAMP)\n"
        "LINE 1: WITH RECURSIVE r(l) AS (SELECT NULL UNION ALL SELECT list_contains(l, 1) FROM r)\n"
        "                                                                           ^");
  // What is missing at the end is missing after the last word. There is nothing to show of an empty text.
  CHECK(error("SELECT id FROM words WHERE\n\n -- nothing\n") ==
        "SQL error at line 1, column 27: unexpected token in expression: end of input\n"
        "LINE 1: SELECT id FROM words WHERE\n"
        "                                  ^");
  CHECK(FirstLine(error(" \n ")) == error(" \n "));

  // A tab is one column. It becomes a space, or it would move the mark. A line can end as on Windows.
  CHECK(error("SELECT id,\r\n\t\tnope\tAS n\r\nFROM words") == unknown("2, column 3") + "\nLINE 2:   nope AS n\n          ^");
  // Columns count characters, and not their bytes.
  CHECK(error("SELECT '\u00e4\u00f6\u00fc', nope FROM words") == unknown("1, column 15") +
        "\nLINE 1: SELECT '\u00e4\u00f6\u00fc', nope FROM words\n                      ^");
  // The mark allows for characters that are two columns wide in a terminal, or none, as an accent of its own.
  CHECK(error("SELECT '\u6771\u4eac\U0001f642', nope FROM words") == unknown("1, column 15") +
        "\nLINE 1: SELECT '\u6771\u4eac\U0001f642', nope FROM words\n                         ^");
  CHECK(error("SELECT 'e\u0301', nope FROM words") == unknown("1, column 14") +
        "\nLINE 1: SELECT 'e\u0301', nope FROM words\n                    ^");
  // Whoever reads the error may expect valid UTF-8.
  CHECK(error("SELECT id AS \u00e4 FROM words") == "SQL error at line 1, column 14: unexpected character: '\u00e4'\n"
                                                 "LINE 1: SELECT id AS \u00e4 FROM words\n"
                                                 "                     ^");
  CHECK(error("SELECT /* \xff\xc3 */ nope FROM words") == unknown("1, column 17") +
        "\nLINE 1: SELECT /* ?? */ nope FROM words\n                        ^");
}

// Another language can plan with the tables of SQL. It says where its text names one by a line and a column.
void AnotherLanguageShowsItsOwnLine() {
  WithWords words;
  const auto table = words.session.Sql("SELECT 1.5 AS price");
  const auto error = ErrorOf([&] {
    (void)words.session.Sancho("-- \u00e4\ninput trades\n  price : float\n\ntable result: each row of trades\n  keep price\n",
                               {}, {{"trades", table}, {"TRADES", table}});
  });
  CHECK(error == "Sancho error at line 2, column 7: ambiguous per-call table name: trades\nLINE 2: input trades\n              ^");
  const sql::SqlText text("a\n\u00e4b\n");
  CHECK(text.At(1, 1).offset == 0 && text.At(2, 1).offset == 2 && text.At(2, 2).offset == 4 && text.At(2, 9).offset == 5);
  CHECK(text.At(3, 1).offset == 6 && text.At(9, 9).offset == 6);
}

// Of a long line, which programs write, the error has a part with the place in it.
void ALongLineIsCut() {
  WithWords words;
  std::string before, after;
  for (int i = 0; i < 100; ++i) {
    before += "'\u00e4' AS a" + std::to_string(i) + ", ";
    after += ", '\u00f6' AS b" + std::to_string(i);
  }
  const auto shown = [&](const std::string& items) {
    const auto error = ErrorOf([&] { (void)words.session.Execute("SELECT " + items + " FROM words"); });
    const auto line = error.find("\nLINE 1: ") + 1, mark = error.find('\n', line) + 1;
    CHECK(error.substr(0, line).find("unknown column: nope\n") != std::string::npos);
    // The mark is below the word. Each letter of two bytes before it is one column.
    auto text = error.substr(line, mark - line - 1);
    const auto word = text.find("nope");
    const auto accents = std::ranges::count(text.substr(0, word), '\xc3');
    CHECK(error.substr(mark) == std::string(word - static_cast<size_t>(accents), ' ') + "^");
    return text.substr(8);
  };
  const auto size = [](const std::string& text) { return text.size() - static_cast<size_t>(std::ranges::count(text, '\xc3')); };
  CHECK(shown("nope").starts_with("SELECT nope FROM"));
  const auto first = shown("nope" + after), last = shown(before + "nope"), middle = shown(before + "nope" + after);
  CHECK(first.starts_with("SELECT nope, '\u00f6' AS b0") && first.ends_with("...") && size(first) == 83);
  CHECK(last.starts_with("...") && last.ends_with("nope FROM words") && size(last) == 83);
  CHECK(middle.starts_with("...") && middle.ends_with("...") && size(middle) == 86);
  // One byte less or more than fits.
  const auto fits = [](size_t n) { return "'" + std::string(n - std::string_view("SELECT '', nope FROM words").size(), 'x') + "', nope"; };
  CHECK(shown(fits(80)).size() == 80 && !shown(fits(80)).starts_with("..."));
  CHECK(shown(fits(81)).size() == 83 && shown(fits(81)).starts_with("..."));
}

void APlaceInAnotherStatementSaysSo() {
  WithWords words;
  auto& session = words.session;
  const auto numbers = session.Sql(kNumbers);
  CHECK(Error(numbers) == At(12));
  CHECK(Error(session.Sql("SELECT n + 1 AS m FROM given", {}, {{"given", numbers}})) == At(12, " of the statement behind 'given'"));
  // The place in the statement itself needs no name.
  CHECK(Error(session.Sql("SELECT CAST(id || 'x' AS INTEGER) AS m FROM given", {}, {{"given", numbers}})) == At(8));
  // Through a second statement, and with other steps on top.
  const auto more = session.Sql("SELECT n + 1 AS m FROM inner_one", {}, {{"inner_one", session.Sql(kNumbers)}}).Filter(Col("m").Greater(Lit(int64_t{0})));
  CHECK(Error(session.Sql("SELECT m FROM outer_one", {}, {{"outer_one", more}})) == At(12, " of the statement behind 'inner_one'"));
  // No statement joins these two, so both go by the name of what they are part of.
  const auto both = session.Sql(kNumbers).UnionAll(session.Sql(kNumbers));
  CHECK(Error(both) == At(12));
  CHECK(Error(session.Sql("SELECT n FROM both_of_them", {}, {{"both_of_them", both}})) == At(12, " of the statement behind 'both_of_them'"));
  // Two statements read this one by different names. An error cannot tell which of them runs, so it gives no name.
  const auto shared = session.Sql(kNumbers);
  const auto first = session.Sql("SELECT n + 1 AS m FROM one", {}, {{"one", shared}});
  CHECK(Error(first) == At(12, " of the statement behind 'one'") && Error(first) == Error(session.Sql("SELECT max(n) AS m FROM one", {}, {{"one", shared}})));
  const auto second = session.Sql("SELECT n + 2 AS m FROM two", {}, {{"two", shared}});
  CHECK(Error(first) == At(12, " of another statement") && Error(second) == Error(first));
  // A view has a name of its own.
  (void)session.Execute("CREATE VIEW v AS SELECT CAST(s AS INTEGER) AS n FROM words");
  const auto reader = session.Sql("SELECT n FROM v");
  CHECK(Error(reader) == At(8, " of view 'v'"));
  CHECK(Error(session.Sql("SELECT n FROM r", {}, {{"r", reader}})) == At(8, " of view 'v'"));
}

// Gives its rows only when somebody opens it.
class LateRows : public BatchSource {
 public:
  explicit LateRows(const Table& rows) : schema_(rows.schema()), rows_(rows.batches().front()) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    open.wait();
    return std::exchange(rows_, std::nullopt);
  }
  void RequestCancel() noexcept override {}
  std::latch open{1};

 private:
  const Schema schema_;
  std::optional<Batch> rows_;
};

// The rows of a part that is evaluated once come in the place of that part, and what reads them is bound again.
void ASubqueryOverASharedPartKeepsItsPlace() {
  WithWords words;
  auto& session = words.session;
  const auto error = [&](const std::string& sql) {
    const auto source = std::make_shared<LateRows>(session.Sql("SELECT id FROM words").Collect());
    source->open.count_down();
    return Error(session.Sql(sql, {}, {{"stream", session.FromSource(source)}}));
  };
  const auto at = [](int column) { return "SQL error at line 1, column " + std::to_string(column) + ": scalar subquery returned more than one row"; };
  CHECK(error("SELECT (SELECT id FROM words) AS a") == at(8));
  CHECK(error("SELECT (SELECT id FROM stream) AS a, (SELECT max(id) FROM stream) AS b") == at(8));
  CHECK(error("SELECT (SELECT max(id) FROM stream) AS a, (SELECT id FROM stream) AS b") == at(43));
}

// Places point to texts that belong to the queries of a statement and to their runs.
void AnErrorCanComeAfterTheStatementIsGone() {
  WithWords words;
  auto& session = words.session;
  const auto source = std::make_shared<LateRows>(session.Sql("SELECT id, s FROM words").Collect());
  auto rows = [&] {
    const auto given = session.Sql("SELECT id, CAST(s AS INTEGER) AS n FROM late", {}, {{"late", session.FromSource(source)}});
    return session.Sql("SELECT n + 1 AS m FROM given", {}, {{"given", given}}).Stream();
  }();
  source->open.count_down();  // Now no query is left, and only the run can still hold the texts.
  CHECK(FirstLine(ErrorOf([&] { while (rows.Next()) {} })) == At(12, " of the statement behind 'given'"));
}

// Outside of SQL, queries can be joined to a chain of any length, and one can be there many times. A statement that reads the
// last of them gives its name to all texts below.
void ANameReachesTheTextsBelowOnce() {
  using detail::SourceTexts;
  const auto text = std::make_shared<const sql::SqlText>("SELECT 1");
  auto last = std::make_shared<SourceTexts>();
  last->Add(text);
  const auto above = [](std::initializer_list<std::shared_ptr<const SourceTexts>> texts) {
    auto next = std::make_shared<SourceTexts>();
    for (const auto& each : texts) next->Add(each);
    return next;
  };
  for (int i = 0; i < 64; ++i) last = above({above({last}), above({last})});  // 2 to the power of 64 ways to the text
  for (int i = 0; i < 1'000'000; ++i) last = above({last});
  last->ReadAs("all");
  CHECK(text->Describe(0, "x").find(" of the statement behind 'all': x") != std::string::npos);
}

// The planner computes constants early if it can, and drops the error if not. Looking for the place of each such error in a
// long statement took longer than all the rest.
void ADroppedErrorLooksForNoPlace() {
  struct Counted : detail::SourceText {
    std::string Describe(uint64_t at, const std::string& message) const override {
      ++asked;
      return std::to_string(at) + ": " + message;
    }
    bool Describes(std::string_view message) const override { return message.starts_with("7: "); }
    void ReadAs(const std::string&) const override {}
    mutable int asked = 0;
  } text;
  const Session session{MakeTestRuntime({1, 1, 64 << 20}), 16 << 20};
  const auto cast = [&] {
    const detail::PlaceScope here({&text, 7});
    return Lit("two").Cast(Type::Int32);
  }();
  CHECK(!sql::TryFoldConstant(session, cast, Type::Int32));
  CHECK(text.asked == 0);
  CHECK(ErrorOf([&] { (void)sql::FoldConstant(session, cast, Type::Int32); }) == std::string("7: ") + kFails);
  CHECK(text.asked == 1);
}

// A function of the host can keep what it makes while a statement is planned. The statement takes its text along when it goes.
void WhatTheHostMakesHasNothingOfTheStatement() {
  WithWords words;
  auto& session = words.session;
  std::optional<Expr> kept;
  std::optional<Query> planned;
  session.RegisterTableFunction("acme_words", {{}, [&](const BindContext& context, const TableFunctionCall&) {
    kept = Col("s").Cast(Type::Int32).Alias("n");
    planned = context.session().Sql(kNumbers);
    return context.session().Sql("SELECT id, s FROM words");
  }});
  // It is called while the CAST is bound, whose place is the one that everything would get.
  CHECK(Error(session.Sql("SELECT CAST((SELECT max(s) FROM acme_words()) AS INTEGER) AS m")) == At(8));
  CHECK(kept && planned);
  CHECK(Error(session.Sql("SELECT id, s FROM words").Select({*kept})) == kFails);
  CHECK(Error(*planned) == At(12));
}
}  // namespace

int main() {
  RUN(TheLineIsBelowTheMessage());
  RUN(ALongLineIsCut());
  RUN(AnotherLanguageShowsItsOwnLine());
  RUN(APlaceInAnotherStatementSaysSo());
  RUN(ASubqueryOverASharedPartKeepsItsPlace());
  RUN(AnErrorCanComeAfterTheStatementIsGone());
  RUN(ANameReachesTheTextsBelowOnce());
  RUN(ADroppedErrorLooksForNoPlace());
  RUN(WhatTheHostMakesHasNothingOfTheStatement());
  std::cout << "sql_places_test passed\n";
}
