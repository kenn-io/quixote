// SPDX-License-Identifier: MIT
// The place that a SQL error names, where one statement reads the query of another, and how long the texts live that places
// point to. tests/sql/expressions/places_of_errors.test has the places within one statement.
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include "check.h"
#include "place.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
constexpr auto kFails = "invalid cast: a string cannot be converted to int32";
const std::string kNumbers = "SELECT id, CAST(s AS INTEGER) AS n FROM words";  // The cast is at column 12.

std::string ErrorOf(const std::function<void()>& run) {
  try { run(); } catch (const EngineError& error) { return error.what(); }
  return "no error";
}
std::string Error(const Query& query) { return ErrorOf([&] { (void)query.Collect(); }); }
std::string At(int column, const std::string& where = "") {
  return "SQL error at line 1, column " + std::to_string(column) + where + ": " + kFails;
}

struct WithWords {
  Session session{MakeTestRuntime({2, 1, 64 << 20}), 16 << 20};
  WithWords() { (void)session.Execute("CREATE TABLE words AS SELECT * FROM (VALUES (1, '1'), (2, 'two'), (3, '3')) AS v(id, s)"); }
};

void APlaceInAnotherStatementSaysSo() {
  WithWords words;
  auto& session = words.session;
  const auto numbers = session.Sql(kNumbers);
  CHECK(Error(numbers) == At(12));
  CHECK(Error(session.Sql("SELECT n + 1 AS m FROM given", {}, {{"given", numbers}})) == At(12, " of the statement behind 'given'"));
  // The place in the statement itself needs no name.
  CHECK(Error(session.Sql("SELECT CAST(id || 'x' AS INTEGER) AS m FROM given", {}, {{"given", numbers}})) == At(8));
  // Through a second statement, and with other steps on top.
  const auto more = session.Sql("SELECT n + 1 AS m FROM inner_one", {}, {{"inner_one", numbers}}).Filter(Col("m").Greater(Lit(int64_t{0})));
  CHECK(Error(session.Sql("SELECT m FROM outer_one", {}, {{"outer_one", more}})) == At(12, " of the statement behind 'inner_one'"));
  // No statement joins these two, so both go by the name of what they are part of.
  const auto both = session.Sql(kNumbers).UnionAll(session.Sql(kNumbers));
  CHECK(Error(both) == At(12));
  CHECK(Error(session.Sql("SELECT n FROM both_of_them", {}, {{"both_of_them", both}})) == At(12, " of the statement behind 'both_of_them'"));
  // A view has a name of its own.
  (void)session.Execute("CREATE VIEW v AS SELECT CAST(s AS INTEGER) AS n FROM words");
  const auto reader = session.Sql("SELECT n FROM v");
  CHECK(Error(reader) == At(8, " of view 'v'"));
  CHECK(Error(session.Sql("SELECT n FROM r", {}, {{"r", reader}})) == At(8, " of view 'v'"));
}

// Places point to texts that belong to the queries of a statement and to their runs.
void AnErrorCanComeAfterTheStatementIsGone() {
  WithWords words;
  auto& session = words.session;
  auto rows = [&] {
    return session.Sql("SELECT n + 1 AS m FROM given", {}, {{"given", session.Sql(kNumbers)}}).Stream();
  }();
  CHECK(ErrorOf([&] { while (rows.Next()) {} }) == At(12, " of the statement behind 'given'"));

  // Statements that each read the one before are a chain, however long. Letting go of it takes no more stack for that.
  auto chain = std::make_shared<detail::SourceTexts>();
  for (int i = 0; i < 1'000'000; ++i) {
    auto next = std::make_shared<detail::SourceTexts>();
    next->Add(std::shared_ptr<const detail::SourceTexts>(std::exchange(chain, nullptr)));
    chain = std::move(next);
  }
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
  RUN(APlaceInAnotherStatementSaysSo());
  RUN(AnErrorCanComeAfterTheStatementIsGone());
  RUN(WhatTheHostMakesHasNothingOfTheStatement());
  std::cout << "sql_places_test passed\n";
}
