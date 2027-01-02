// SPDX-License-Identifier: MIT
// The second query that is faster with numbers for the texts of a table makes them, and later ones use them. The answers have to be those for the
// same texts without numbers, and nobody may need more memory, or wait longer, because the numbers are there.
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "batch.h"
#include "check.h"
#include "nested.h"
#include "quixote/memory.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "text_hash.h"
#include "text_numbers.h"
#include "utf8.h"

namespace {
using namespace quixote;
// `i`, and texts of several kinds.
const std::string kRows = R"(
  SELECT i, CASE WHEN i % 17 <> 3 THEN 'key ' || i * 31 % 19 END AS few, CASE i % 3 WHEN 0 THEN '' WHEN 1 THEN 'x' END AS empty,
    'number ' || i * 7919 % 3000 AS many, 'a text of more than sixteen bytes ' || i * 7919 % 300 AS long, 'row ' || i AS alone,
    chr(65 + i * 7919 % 676 // 26) || chr(65 + i * 7919 % 676 % 26) AS short, 'X' || chr(65 + i * 7919 % 676 // 26) || chr(65 + i * 7919 % 676 % 26) AS code, CAST(NULL AS VARCHAR) AS nothing, 'since ' || i // 500 AS late, i * 271 % 1009 AS v
  FROM range(ROWS) t(i))";
enum Columns_ : size_t { kFew = 1, kEmpty, kMany, kLong, kAlone, kShort, kCode, kNothing, kLate };

std::shared_ptr<detail::MemoryLedger> LedgerOf(const Session& session) { return detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session)); }
Table Rows(const Session& session, int64_t rows) {
  auto sql = kRows;
  sql.replace(sql.find("ROWS"), 4, std::to_string(rows));
  return session.Sql(sql).Collect();
}
// The same rows but the first three of each batch, as views of the same buffers. So their NULLs do not begin at a whole byte.
Table Shifted(const Session& session, const Table& table) {
  const auto budget = std::make_shared<detail::QueryBudget>(LedgerOf(session), 1 << 20);
  std::vector<Batch> batches;
  for (const auto& batch : table.batches()) {
    const auto all = detail::Columns(batch);
    std::vector<detail::Column> columns(all.begin(), all.end());
    for (auto& column : columns) column.offset += 3;
    batches.push_back(detail::MakeBatch(budget, table.schema(), batch.num_rows() - 3, columns));
  }
  return Table::FromBatches(table.schema(), std::move(batches));
}
// The second time it makes the numbers.
void Twice(const Session& session, const std::string& sql) {
  for (int turn = 0; turn < 2; ++turn) (void)session.Sql(sql).Collect();
}
std::vector<std::string> Lines(const Table& table) {
  std::vector<std::string> lines;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) lines.push_back(detail::ShowRow(batch, row));
  std::ranges::sort(lines);
  return lines;
}
// How many batches have numbers for the column. They have to fit its texts.
size_t Numbered(const Table& table, size_t column) {
  size_t found = 0;
  for (const auto& batch : table.batches()) {
    auto* const piece = detail::FindPieceOf(batch, column);
    if (!piece) continue;
    const detail::NumberedPiece::Reading reading(*piece);
    if (!reading) continue;
    ++found;
    const auto [store, texts] = reading.texts()->known();
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      const auto text = detail::StringAt(detail::Columns(batch)[column], row);
      if (!text) continue;
      const auto* const at = reading.numbers() + row * reading.width();
      const auto number = std::to_integer<uint32_t>(at[0]) | (reading.width() == 2 ? std::to_integer<uint32_t>(at[1]) << 8 : 0);
      CHECK(number < texts && number <= reading.highest());
      const auto begin = store->starts()[number], end = store->starts()[number + 1];
      CHECK(std::string_view(store->bytes() + begin, static_cast<size_t>(end - begin)) == *text);
    }
  }
  return found;
}

const std::vector<std::string> kQueries{
    "SELECT few, count(*) AS n, sum(v) AS a FROM t GROUP BY few",
    "SELECT empty, count(*) AS n, min(few) AS a FROM t GROUP BY empty",
    "SELECT many, few, count(*) AS n FROM t GROUP BY many, few",
    "SELECT long, count(DISTINCT few) AS n, max(many) AS m FROM t GROUP BY long",
    "SELECT count(DISTINCT many) AS a, count(DISTINCT long) AS b, count(DISTINCT nothing) AS c FROM t",
    "SELECT max(long) AS a, min(few) AS b, max(nothing) AS c, max(empty) AS d FROM t",
    "SELECT DISTINCT few, empty FROM t",
    "SELECT nothing, short, code, count(*) AS n FROM t GROUP BY nothing, short, code",
    "SELECT alone, count(*) AS n FROM t GROUP BY alone HAVING alone < 'row 11'",
    "SELECT u.v AS v, count(*) AS n FROM t JOIN (SELECT many, v FROM t WHERE i < 500) u ON t.many = u.many GROUP BY u.v",
    "SELECT few, count(*) AS n FROM t LEFT JOIN (SELECT long AS k FROM t WHERE i < 99) u ON t.long = u.k GROUP BY few",
    "SELECT few, count(*) AS n FROM t WHERE v < 300 GROUP BY few",
    // Each batch has texts that none before it has.
    "SELECT late, few, count(*) AS n FROM t GROUP BY late, few",
    "SELECT k, count(*) AS n FROM (SELECT few AS k FROM t UNION ALL SELECT many FROM t) q GROUP BY k"};

void SameRows(size_t threads) {
  const auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30});
  const Session maker(runtime, uint64_t{1} << 28);
  const auto all = Rows(maker, 12000), rows = Shifted(maker, all);
  for (const auto& query : kQueries) {
    Session with(runtime, uint64_t{1} << 28), without(runtime, uint64_t{1} << 28);
    // Each query begins with new batches, which have no numbers.
    with.RegisterTable("t", Shifted(maker, all));
    // A text that is computed has none.
    without.RegisterTable("rows", rows);
    std::string columns;
    for (const auto* name : {"few", "empty", "many", "long", "alone", "short", "code", "nothing", "late"}) columns += std::string(", ") + name + " || '' AS " + name;
    (void)without.Execute("CREATE VIEW t AS SELECT i" + columns + ", v FROM rows");
    const auto want = Lines(without.Sql(query).Collect());
    for (int turn = 0; turn < 4; ++turn)
      if (Lines(with.Sql(query).Collect()) != want) throw std::runtime_error("other rows in turn " + std::to_string(turn) + ": " + query);
  }
}

// Later batches have texts that the first one does not have. A dictionary that a query got before does not do for their numbers, because the next
// step may have made room for as many entries as it had.
void EachNumberHasItsEntry() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Session session(runtime, uint64_t{1} << 28);
  const auto table = Rows(session, 100000);
  const auto budget = std::make_shared<detail::QueryBudget>(LedgerOf(session), 1 << 28);
  CHECK(!detail::ColumnNumbers::Of(table, kLate, budget, 1, true));
  for (const bool there : {false, true}) {
    const auto numbers = detail::ColumnNumbers::Of(table, kLate, budget, 1, true);
    CHECK(numbers && numbers->AreThere() == there);
    for (const auto& batch : table.batches()) {
      const auto column = numbers->Read(batch, 0);
      CHECK(column && detail::Dictionary(*column));
      const detail::StringColumnView texts(detail::Columns(batch)[kLate]), entries(*detail::Dictionary(*column));
      const auto* const number = reinterpret_cast<const uint32_t*>(column->values.data()) + column->offset;
      for (uint64_t row = 0; row < batch.num_rows(); ++row) CHECK(number[row] < column->children->length && *entries.Get(number[row]) == *texts.Get(row));
    }
  }
}

// Which columns get numbers, in how many bytes, and that they stay the same.
void MadeOnce() {
  const auto runtime = MakeTestRuntime({2, 1, uint64_t{1} << 30});
  Session session(runtime, uint64_t{1} << 28);
  const auto table = Rows(session, 100000);
  session.RegisterTable("t", table);
  const auto all = table.batches().size();
  const auto run = [&](const std::string& sql) { (void)session.Sql(sql).Collect(); };
  const auto twice = [&](const std::string& sql) { Twice(session, sql); };
  // Not for texts that are only read within a group, sorted, returned or stored, and not for a filter.
  twice("SELECT v, max(few) AS m FROM t GROUP BY v");
  twice("SELECT few, count(*) AS n FROM t WHERE i < 50 GROUP BY few");
  twice("SELECT few, i FROM t");
  (void)session.Execute("CREATE TABLE stored AS SELECT * FROM t; CREATE TABLE changed AS SELECT i + 1 AS i, few FROM t");
  for (size_t c = kFew; c <= kNothing; ++c) CHECK(!Numbered(table, c));
  // A single query leaves nothing behind.
  const auto ledger = LedgerOf(session);
  run("SELECT few, count(*) AS n FROM t GROUP BY few");
  CHECK(!Numbered(table, kFew) && !ledger->leftovers.bytes());
  run("SELECT few, many, count(*) AS n FROM t GROUP BY few, many");
  CHECK(Numbered(table, kFew) == all && !Numbered(table, kMany));
  twice("SELECT many, long, count(*) AS n FROM t GROUP BY many, long");
  twice("SELECT empty, count(*) AS n FROM t GROUP BY empty");
  CHECK(Numbered(table, kMany) == all && Numbered(table, kLong) == all && Numbered(table, kEmpty) == all);
  const auto reading = [&](size_t column) { return detail::NumberedPiece::Reading(detail::PieceOf(table.batches().front(), column)); };
  CHECK(reading(kFew).width() == 1 && reading(kEmpty).width() == 1 && reading(kMany).width() == 2 && reading(kLong).width() == 2);
  // Later queries read them, also with a filter.
  auto& counts = detail::CountsOfNumberedPieces();
  for (const std::string filter : {"", "WHERE v < 500"}) {
    counts.made = counts.read = 0;
    run("SELECT many, count(*) AS n FROM t " + filter + " GROUP BY many");
    CHECK(!counts.made && counts.read == all);
  }
  // Two bytes are at most 2/7 of a text with three letters and its offset, but more of one with two. And no text comes twice in the other one.
  twice("SELECT code, count(*) AS n FROM t GROUP BY code");
  CHECK(Numbered(table, kCode) == all);
  twice("SELECT short, count(*) AS n FROM t GROUP BY short");
  twice("SELECT alone, count(*) AS n FROM t GROUP BY alone");
  CHECK(!Numbered(table, kShort) && !Numbered(table, kAlone));
  for (const auto column : {kShort, kAlone}) CHECK(detail::FindPieceOf(table.batches().front(), column)->IsHopeless());
  // What they take.
  uint64_t bytes = 0;
  for (const auto column : {kFew, kEmpty, kMany, kLong, kCode}) bytes += 100000 * reading(column).width();
  CHECK(ledger->leftovers.bytes() > bytes && ledger->leftovers.bytes() < bytes + 400000 && runtime->stats().kept_bytes >= bytes);
}

// Numbers go with their batch, whatever ends it: the table, or a statement that changes its rows. A batch that stays as it is keeps them. And as long as
// somebody reads the old rows, these keep theirs.
void GoneWithTheBatch() {
  const auto runtime = MakeTestRuntime({2, 1, uint64_t{1} << 30});
  const auto rows = Rows(Session(runtime, uint64_t{1} << 28), 50000);
  const std::string query = "SELECT few, count(*) AS n, sum(i) AS s FROM t GROUP BY few";
  for (const std::string change : {"DROP TABLE t", "CREATE OR REPLACE TABLE t AS SELECT 1 AS i, 'one' AS few", "UPDATE t SET few = upper(few)", "DELETE FROM t WHERE i % 2 = 1", "DELETE FROM t",
                                   "INSERT INTO t SELECT i + 50000, few FROM t WHERE i < 20000"})
    for (const bool reads : {false, true}) {
      Session session(runtime, uint64_t{1} << 28), plain(runtime, uint64_t{1} << 28);
      const auto ledger = LedgerOf(session);
      for (auto* some : {&session, &plain}) {
        some->RegisterTable("rows", rows);
        (void)some->Execute("CREATE TABLE t AS SELECT i, few FROM rows");
        some->Unregister("rows");
      }
      const auto old = Lines(plain.Sql(query).Collect());
      Twice(session, query);
      const auto before = ledger->leftovers.bytes();
      CHECK(before >= 50000);
      // The stream holds the rows that the table had.
      auto stream = session.Sql("SELECT i, few FROM t").Stream();
      uint64_t seen = reads ? stream.Next()->num_rows() : 0;
      if (!reads) stream.Close();
      for (auto* some : {&session, &plain}) (void)some->Execute(change);
      if (reads) {
        CHECK(ledger->leftovers.bytes() >= 50000);
        while (const auto batch = stream.Next()) seen += batch->num_rows();
        CHECK(seen == 50000);
        stream.Close();
      }
      const bool some_stay = change.starts_with("INSERT");
      const auto after = ledger->leftovers.bytes();
      if (some_stay ? !after || after > before : after != 0) throw std::runtime_error(std::to_string(after) + " of " + std::to_string(before) + " bytes are left after " + change);
      if (change.starts_with("DROP")) continue;
      for (int turn = 0; turn < 2; ++turn) CHECK(Lines(session.Sql(query).Collect()) == Lines(plain.Sql(query).Collect()));
    }
  CHECK(!LedgerOf(Session(runtime, 1 << 20))->leftovers.bytes());
}

// Queries that begin at the same time make one dictionary together. Where one of them makes the numbers of a batch, the others read its texts.
void TogetherFromTheStart() {
  const auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30});
  Session session(runtime, uint64_t{1} << 27);
  const std::string query = "SELECT many, count(*) AS n FROM t GROUP BY many";
  const auto all = Rows(session, 40000);
  for (int turn = 0; turn < 10; ++turn) {
    const auto table = Shifted(session, all);
    session.RegisterTable("t", table);
    const auto want = Lines(session.Sql(query).Collect());
    std::atomic<bool> wrong{false};
    std::vector<std::thread> threads;
    for (int thread = 0; thread < 4; ++thread) threads.emplace_back([&] { wrong = wrong || Lines(session.Sql(query).Collect()) != want; });
    for (auto& thread : threads) thread.join();
    if (wrong || Numbered(table, kMany) != table.batches().size()) throw std::runtime_error(std::to_string(wrong) + " wrong, " + std::to_string(Numbered(table, kMany)) + " of " + std::to_string(table.batches().size()) + " batches have numbers in turn " + std::to_string(turn) + (detail::FindPieceOf(table.batches().front(), kMany)->IsHopeless() ? ", hopeless" : ""));
    const detail::NumberedTexts* texts = nullptr;
    for (const auto& batch : table.batches()) {
      const detail::NumberedPiece::Reading reading(detail::PieceOf(batch, kMany));
      CHECK(!texts || texts == reading.texts().get());
      texts = reading.texts().get();
    }
  }
}

// The numbers go when a query needs the memory, and come again.
void GivenBack() {
  const auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto table = Rows(session, 200000);
  session.RegisterTable("t", table);
  const std::string query = "SELECT many, count(*) AS n FROM t GROUP BY many";
  const auto want = Lines(session.Sql(query).Collect());
  (void)session.Sql(query).Collect();
  const auto ledger = LedgerOf(session);
  const auto all = table.batches().size();
  CHECK(Numbered(table, kMany) == all);
  const auto held = runtime->stats().held_bytes, left = ledger->leftovers.bytes();
  // Whoever takes all that is left gets it.
  {
    const auto budget = std::make_shared<detail::QueryBudget>(ledger, (64 << 20) - held);
    const auto most = detail::MutableBuffer::Allocate(budget, (64 << 20) - held - left / 2);
    CHECK(!ledger->leftovers.bytes() && !Numbered(table, kMany));
    CHECK(most.size());
  }
  CHECK(Lines(session.Sql(query).Collect()) == want && Numbered(table, kMany) == all);
}

// All of them together take a sixteenth of the memory at most.
void NeverTooMany() {
  const auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  const Session maker(MakeTestRuntime({1, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  session.RegisterTable("t", maker.Sql("SELECT 'a ' || i % 3000 AS a, 'b ' || i * 7 % 3000 AS b, 'c ' || i * 11 % 3000 AS c FROM range(400000) t(i)").Collect());
  const auto ledger = LedgerOf(session);
  // Those of each column take 800 kB, and all may have 2 MiB.
  for (const auto* column : {"a", "b", "c"}) {
    Twice(session, std::string("SELECT ") + column + ", count(*) AS n FROM t GROUP BY " + column);
    CHECK(ledger->leftovers.bytes() <= (32 << 20) / 16);
  }
  CHECK(ledger->leftovers.bytes() > 1600000);
}

// With little memory a query makes no numbers. And where it finds some, it needs no more memory than without.
void LittleMemory() {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Session maker(runtime, uint64_t{1} << 28);
  const auto with = Rows(maker, 40000), without = Rows(maker, 40000);
  const auto run = [&](const Table& table, const std::string& query, uint64_t limit) {
    Session session(runtime, limit);
    session.RegisterTable("t", table);
    try { Twice(session, query); }
    catch (const EngineError& error) { if (error.code() != ErrorCode::ResourceLimit) throw; return false; }
    return true;
  };
  const std::string two = "SELECT many, long, count(*) AS n FROM t GROUP BY many, long";
  CHECK(run(without, two, 15 << 20) && !Numbered(without, kMany) && run(with, two, 16 << 20) && Numbered(with, kMany) == with.batches().size());
  // A thread notes the new texts of a batch until all have a number. Here these are too many for 16 MiB, but not for more.
  const auto new_texts = maker.Sql("SELECT 'text ' || i // 2 % 6000 AS s FROM range(60000) t(i)").Collect();
  const std::string one = "SELECT s, count(*) AS n FROM t GROUP BY s";
  CHECK(run(new_texts, one, 16 << 20) && !Numbered(new_texts, 0) && run(new_texts, one, 256 << 20) && Numbered(new_texts, 0) == new_texts.batches().size());
  for (const auto& query : {two, std::string("SELECT count(DISTINCT many) AS a, count(DISTINCT long) AS b FROM t"), std::string("SELECT max(long) AS a, min(many) AS b FROM t")}) {
    uint64_t limit = 64 << 10;
    while (!run(without, query, limit)) limit += limit / 8;
    CHECK(!Numbered(without, kMany));
    if (!run(with, query, limit)) throw std::runtime_error("with " + std::to_string(limit) + " bytes this works only without numbers: " + query);
  }
}

// Nobody who wants to keep nothing between queries gets any.
void NoneIsKept() {
  auto options = RuntimeOptions{1, 1, uint64_t{1} << 30};
  options.kept_memory_limit = 0;
  Session session(MakeTestRuntime(options), uint64_t{1} << 28);
  const auto table = Rows(session, 50000);
  session.RegisterTable("t", table);
  Twice(session, "SELECT few, count(*) AS n FROM t GROUP BY few");
  CHECK(!Numbered(table, kFew) && !LedgerOf(session)->leftovers.bytes());
}

// Two runtimes can have the same table. The numbers belong to the memory of the one that made them, and go when it is closed.
void TwoRuntimes() {
  Session second(MakeTestRuntime({2, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  const auto table = Rows(second, 50000);
  second.RegisterTable("t", table);
  const std::string query = "SELECT many, count(*) AS n FROM t GROUP BY many";
  std::vector<std::string> want;
  {
    Session first(MakeTestRuntime({2, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
    first.RegisterTable("t", table);
    Twice(first, query);
    want = Lines(first.Sql(query).Collect());
    CHECK(Numbered(table, kMany) == table.batches().size());
    CHECK(Lines(second.Sql(query).Collect()) == want && !LedgerOf(second)->leftovers.bytes());
  }
  CHECK(!Numbered(table, kMany) && Lines(second.Sql(query).Collect()) == want);
  CHECK(Numbered(table, kMany) == table.batches().size() && LedgerOf(second)->leftovers.bytes());
}

// The parts that threads share, without a query around them. All threads add the same texts, each in an order of its own.
void OneNumberForEachText() {
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  constexpr size_t kThreads = 4, kTexts = 3000, kStep = 50;
  std::vector<std::string> texts;
  for (size_t i = 0; i < kTexts; ++i) texts.push_back("text " + std::to_string(i));
  const auto known = std::make_shared<detail::NumberedTexts>(ledger, 1 << 20);
  std::vector<std::vector<uint32_t>> numbers(kThreads, std::vector<uint32_t>(kTexts));
  std::atomic<bool> complete{true};
  std::vector<std::thread> threads;
  for (size_t thread = 0; thread < kThreads; ++thread)
    threads.emplace_back([&, thread] {
      const std::array<size_t, kThreads> factors{1, 7, 1009, 2999};
      for (size_t begin = 0; begin < kTexts; begin += kStep) {
        std::vector<size_t> which;
        std::vector<detail::NumberedTexts::New> step;
        for (size_t i = begin; i < begin + kStep; ++i) {
          which.push_back(i * factors[thread] % kTexts);
          step.push_back({texts[which.back()], detail::HashText64(texts[which.back()])});
        }
        std::vector<uint32_t> found(kStep);
        if (known->Add(step, found.data()) != detail::NumberedTexts::Added::All) complete = false;
        for (size_t i = 0; i < kStep; ++i) numbers[thread][which[i]] = found[i];
      }
    });
  for (auto& thread : threads) thread.join();
  CHECK(complete && known->known().texts == kTexts);
  for (const auto& other : numbers) CHECK(other == numbers.front());
  auto sorted = numbers.front();
  std::ranges::sort(sorted);
  for (size_t i = 0; i < kTexts; ++i) CHECK(sorted[i] == i);
}

// One thread makes the numbers of a piece again and again, two read them, and one takes the memory back.
void PiecesComeAndGo() {
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  constexpr uint64_t kRowsOfPiece = 500;
  std::vector<uint32_t> numbers(kRowsOfPiece);
  for (uint32_t row = 0; row < kRowsOfPiece; ++row) numbers[row] = row * 7 % 256;
  detail::NumberedPiece piece;
  std::atomic<uint64_t> made{0}, read{0}, returned{0};
  std::atomic<bool> wrong{false}, done{false};
  std::vector<std::thread> threads;
  threads.emplace_back([&] {
    while (!done) {
      if (piece.Begin()) piece.Keep(std::make_shared<detail::NumberedTexts>(ledger, 1000), numbers.data(), kRowsOfPiece, 255), ++made;
      std::this_thread::yield();
    }
  });
  for (int reader = 0; reader < 2; ++reader)
    threads.emplace_back([&] {
      while (!done) {
        if (const detail::NumberedPiece::Reading reading(piece); reading) {
          for (uint64_t row = 0; row < kRowsOfPiece; ++row) wrong = wrong || reading.numbers()[row] != std::byte(numbers[row]);
          ++read;
        }
        std::this_thread::yield();
      }
    });
  threads.emplace_back([&] {
    while (!done) {
      ledger->leftovers.GiveBack();
      if (!piece.IsThere()) ++returned;
      std::this_thread::yield();
    }
  });
  while (made < 200 || read < 200 || returned < 200) std::this_thread::yield();
  done = true;
  for (auto& thread : threads) thread.join();
  CHECK(!wrong);
  ledger->leftovers.GiveBack();
  CHECK(!piece.IsThere() && !ledger->leftovers.bytes());
}

// Queries make and read the numbers of one table at the same time, while others take the memory back again and again.
void AtTheSameTime() {
  const auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30});
  Session session(runtime, uint64_t{1} << 26);
  const auto table = Rows(session, 20000);
  session.RegisterTable("t", table);
  const std::vector<std::string> queries{kQueries[0], kQueries[2], kQueries[3], kQueries[9]};
  std::vector<std::vector<std::string>> want;
  for (const auto& query : queries) want.push_back(Lines(session.Sql(query).Collect()));
  const auto ledger = LedgerOf(session);
  std::atomic<size_t> running{queries.size()};
  std::atomic<bool> wrong{false};
  std::vector<std::thread> threads;
  for (size_t q = 0; q < queries.size(); ++q)
    threads.emplace_back([&, q] {
      for (int turn = 0; turn < 4; ++turn) wrong = wrong || Lines(session.Sql(queries[q]).Collect()) != want[q];
      --running;
    });
  while (running) {
    ledger->leftovers.GiveBack();
    std::this_thread::yield();
  }
  for (auto& thread : threads) thread.join();
  CHECK(!wrong);
  ledger->leftovers.GiveBack();
  CHECK(!ledger->leftovers.bytes());
  Twice(session, queries[0]);
  CHECK(Numbered(table, kFew) == table.batches().size());
}
}  // namespace

int main() {
  try {
    RUN(SameRows(1));
    RUN(SameRows(4));
    RUN(EachNumberHasItsEntry());
    RUN(MadeOnce());
    RUN(GoneWithTheBatch());
    RUN(TogetherFromTheStart());
    RUN(GivenBack());
    RUN(NeverTooMany());
    RUN(LittleMemory());
    RUN(NoneIsKept());
    RUN(TwoRuntimes());
    RUN(OneNumberForEachText());
    RUN(PiecesComeAndGo());
    RUN(AtTheSameTime());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
