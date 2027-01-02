// SPDX-License-Identifier: MIT
// Conditions that pick rows one by one: on texts that stay encoded, on two columns together, on lists of numbers, and several of
// them at once. The pages of the columns end at different rows, so what one column selects has to be found in the pages of others.
#include "parquet_answers.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
Table SomeRows() {
  return Make(
      "SELECT i AS id, CASE WHEN i % 17 = 0 THEN NULL ELSE 'mode' || lpad(CAST(i % 123 AS VARCHAR), 3, '0') END AS mode, "
      "CASE WHEN i % 7 = 0 THEN NULL WHEN i % 3 = 0 THEN 'keep' ELSE 'skip' END AS flag, "
      // The texts of w have the parts that are searched in different orders, and characters of several bytes.
      "CASE i % 9 WHEN 0 THEN NULL WHEN 1 THEN i || '-' WHEN 2 THEN i || '-αxxβ' WHEN 3 THEN i || '-βα' WHEN 4 THEN i || '-α' || chr(1) || 'β' WHEN 5 THEN i || '-xxαβ' WHEN 6 THEN i || '-α' "
      "WHEN 7 THEN i || '-β' ELSE i || '-ααβ' END AS w, "
      "CASE i % 10 WHEN 1 THEN 'a' WHEN 2 THEN NULL WHEN 3 THEN '雪' WHEN 5 THEN chr(1) WHEN 6 THEN 'ab' WHEN 7 THEN NULL WHEN 9 THEN 'b' ELSE '' END AS e, "
      // Rows of `dense` are many in one part of the table and few in another.
      "CASE WHEN i % 64 < i // 64 % 17 THEN 'keep' ELSE 'drop' END AS dense, "
      "CASE WHEN i % 19 = 0 THEN NULL ELSE CAST(i % 17 - 8 AS INTEGER) END AS k, "
      "CASE i % 6 WHEN 0 THEN -9223372036854775807 - 1 WHEN 1 THEN -9223372036854775807 WHEN 2 THEN -9223372036854775807 + 62 WHEN 3 THEN -9223372036854775807 + 63 WHEN 4 THEN 9223372036854775807 END AS ends, "
      "CASE i % 6 WHEN 0 THEN CAST('-2147483648' AS INTEGER) WHEN 1 THEN CAST(-2147483647 AS INTEGER) WHEN 2 THEN CAST(-2147483585 AS INTEGER) WHEN 3 THEN CAST(-2147483584 AS INTEGER) "
      "WHEN 4 THEN CAST(2147483647 AS INTEGER) END AS ends32, "
      "CASE WHEN i % 31 = 0 THEN NULL ELSE i % 127 - 63 END AS a, CASE WHEN i % 17 = 0 THEN NULL ELSE i % 101 - 50 END AS b, "
      "CASE WHEN i % 31 = 0 THEN NULL ELSE CAST(i % 127 - 63 AS INTEGER) END AS a32, CASE WHEN i % 17 = 0 THEN NULL ELSE CAST(i % 101 - 50 AS INTEGER) END AS b32, "
      "CASE WHEN i = 191 THEN NULL ELSE DATE '1970-01-01' + CAST(i - 140 AS INTEGER) END AS day, CASE WHEN i = 216 THEN NULL ELSE DATE '1970-01-01' + CAST(i - 141 + i % 3 AS INTEGER) END AS later, "
      "CASE WHEN i % 13 = 0 THEN NULL ELSE i % 5 < 2 END AS yes, CASE WHEN i % 53 = 0 THEN NULL ELSE repeat('é', 1 + i % 89) END AS payload, "
      "CAST(i % 11 * 0.01 AS DECIMAL(4, 2)) AS discount, CAST(i * 37 % 100000 AS DECIMAL(15, 2)) AS price, CAST(1 + i % 50 AS DECIMAL(15, 2)) AS quantity FROM range(4099) AS q(i) ORDER BY i");
}

Lines Conditions() {
  Lines out;
  // Texts that a scan can test without decoding them, next to one on another column of texts.
  for (const std::string text : {"mode = 'mode031'", "mode <> 'mode092'", "mode IN ('mode031', 'mode092', NULL)", "mode NOT IN ('mode031', NULL)", "mode NOT IN ('mode031', 'mode032')", "mode LIKE 'mode1%'",
                                 "mode LIKE '%7'", "mode LIKE '%01%'", "NOT (mode LIKE 'mode_2%')", "mode LIKE 'm%' AND NOT (mode LIKE '%1')", "w LIKE '%α%β%'", "NOT (w LIKE '%α%')", "w LIKE '%α%' AND NOT (w LIKE '%α')",
                                 "w LIKE '%' || chr(1) || '%'", "w LIKE '%xx%'", "NOT (w LIKE '%-β%')"})
    for (const std::string more : {" AND flag = 'keep'", "", " AND dense = 'keep' AND e <> ''"}) out.push_back(text + more);
  for (const std::string empty : {"e <> ''", "'' = e", "NOT (e <> '')", "NOT ('' = e) AND e LIKE '%b'", "w LIKE '%β' AND e <> ''", "e = '' AND NOT (w LIKE '%-%')", "e IS NULL", "e IS NULL OR e = 'b'"}) out.push_back(empty);
  // Lists of numbers, alone and for the rows that a text leaves. Some hold the ends of the type.
  const std::string low = "(-9223372036854775807 - 1)", low32 = "CAST('-2147483648' AS INTEGER)";
  for (const std::string& list : {"ends IN (" + low + ", -9223372036854775745, " + low + ", NULL)", "ends IN (9223372036854775807, " + low + ")", "ends32 IN (" + low32 + ", -2147483585, " + low32 + ", NULL)",
                                 "ends32 IN (2147483647, " + low32 + ")", std::string("k IN (-7, 0, 5, NULL)"), std::string("k NOT IN (-7, 0, 5)"), std::string("id IN (5, 4098, 77, 1031, 1030)")})
    for (const std::string more : {"", " AND flag = 'keep'", " AND dense = 'keep'"}) out.push_back(list + more);
  // Two columns together, behind a list or a text.
  for (const std::string op : {"=", "<>", "<", "<=", ">", ">="})
    for (const std::string& pair : {"a " + op + " b", "a32 " + op + " b32", "a32 " + op + " b"}) out.push_back(pair + " AND mode IN ('mode031', 'mode032', 'mode100', NULL)"), out.push_back(pair);
  for (const std::string both : {"k IN (1, 3) AND day < later AND id <> 8", "a > 1 AND a < b", "a > 1 AND a < b AND k IN (0, 3, 8)", "yes", "NOT yes", "yes IS NULL", "yes AND day >= DATE '1970-06-01'", "yes = (a < b)",
                                 "(mode = 'mode031' AND a < 2) OR (mode = 'mode032' AND a >= 2)", "a >= -40 AND ((flag = 'keep' AND b < 2) OR (flag = 'skip' AND b >= 40))", "(flag = 'keep' AND b < 2) OR k = 5", "true", "false", "id < 0",
                                 // The last word of a mask has three rows, and other words have none or all.
                                 "id >= 64 AND id < 128 AND e <> ''", "id >= 4096", "id > 4097 OR id = 0",
                                 // A join looks for the keys in the pages.
                                 "k IN (SELECT CAST(3 * i AS INTEGER) FROM range(3) AS q(i))", "a > 1 AND a < b AND k IN (SELECT CAST(3 * i AS INTEGER) FROM range(3) AS q(i))",
                                 "mode LIKE '%1' AND flag = 'keep' AND id IN (SELECT 7 * i FROM range(500) AS q(i))", "mode NOT IN (SELECT 'mode0' || (10 + i) FROM range(60) AS q(i))"})
    out.push_back(both);
  return out;
}

struct Layout {
  const char* name;
  size_t threads;
  Coding coding;
  PageLayout pages;
  bool statistics = false;
  Lines plain = {};  // Columns without the coding of the others.
};
void EveryCondition() {
  Lines queries;
  for (const auto& condition : Conditions())
    for (const std::string& query : {"SELECT id, payload, w FROM {} WHERE " + condition + " ORDER BY id", "SELECT payload, mode, flag, e, k FROM {} WHERE " + condition + " ORDER BY id",
                                     "SELECT count(*) AS n, sum(id) AS s, max(payload) AS p, min(w) AS w FROM {} WHERE " + condition})
      queries.push_back(query);
  // Sums that a scan can compute while it filters, as in TPC-H Q6, and numbers of several widths in one expression.
  for (const std::string query : {"SELECT sum(price * discount) AS r FROM {} WHERE day >= DATE '1971-01-01' AND day < DATE '1975-01-01' AND discount BETWEEN 0.05 AND 0.07 AND quantity < 24",
                                  "SELECT sum(price * discount) AS r, count(*) AS n FROM {} WHERE discount >= 0.05 AND discount <= 0.07", "SELECT sum(a) AS r FROM {} WHERE a > 3 AND a <= 40",
                                  "SELECT id, price + discount AS a, price * discount AS b, price <= quantity AS c, discount < quantity AS d FROM {} ORDER BY id",
                                  "SELECT id, (price + quantity) * 2.0 AS a FROM {} WHERE price < quantity ORDER BY id", "SELECT price < quantity AS k, sum(price * discount) AS s, count(*) AS n FROM {} GROUP BY 1 ORDER BY 1"})
    queries.push_back(query);
  const auto rows = SomeRows();
  const Answers answers(rows, queries);
  for (const auto& [name, threads, coding, pages, statistics, plain] : {Layout{"plain", 3, Coding::Plain, {.group_rows = 1031}}, Layout{"dictionaries", 1, Coding::Dictionary, {.group_rows = 2077, .version_2 = true, .runs = true}},
                                                               Layout{"some dictionaries", 3, Coding::Dictionary, {.group_rows = 1031, .codec = Codec::ZSTD}, true, {"mode", "w", "a", "day"}},
                                                               Layout{"dictionaries that end early", 1, Coding::EndsEarly, {}, false, {"payload"}}, Layout{"delta bytes", 3, Coding::DeltaBytes, {.group_rows = 1500, .codec = Codec::SNAPPY}},
                                                               Layout{"an index", 1, Coding::EndsEarly, {.group_rows = 2500, .exact = true, .index = true}, true}}) {
    const bool integers = threads == 1;
    auto columns = PagesOf(rows, {.coding = coding, .decimals_as_integers = integers, .statistics = statistics, .required = {"id", "dense"}});
    for (size_t c = 0; c < columns.size(); ++c) {
      columns[c].page_rows = 61 + 47 * c % 311;
      if (std::ranges::find(plain, columns[c].type.name) != plain.end()) columns[c].coding = Coding::Plain;
    }
    answers.Check(name, {MakeFile(columns, pages)}, threads);
  }
}

// In a plain page the length of a text stands between it and the one before. A search must not take a length for a part of a text.
void LengthsAreNoPartOfAText() {
  const std::string across("a\x01\0\0\0b", 6), none(1, '\0');
  std::vector<std::optional<std::string>> values;
  std::string longer;
  for (int i = 0; i < 64; ++i) longer += "ab";
  for (int i = 0; i < 19; ++i)
    for (const auto& value : {std::string("a"), std::string("b"), across, std::string("a"), std::string("b"), std::string("ab"), std::string(), longer + "雪"}) values.emplace_back(value);
  std::vector<int64_t> ids;
  for (size_t i = 0; i < values.size(); ++i) ids.push_back(static_cast<int64_t>(i));
  for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::DeltaLength}) {
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    const auto scan = ScanParquet(session, {InMemory(MakeFile({Integers("id", ids), Texts("s", values, coding)}))});
    for (const auto& part : {across, std::string("b"), none, std::string("ab"), std::string("a"), std::string("bb"), std::string("b雪")})
      for (const bool negated : {false, true}) {
        Lines expected;
        for (size_t i = 0; i < values.size(); ++i)
          if ((values[i]->find(part) != std::string::npos) != negated) expected.push_back(std::to_string(i));
        const auto match = Col("s").Contains(part);
        CHECK(Rows(scan.Filter(negated ? match.Not() : match).Select({Col("id")}).Collect()) == expected);
      }
  }
}

// Conditions on long texts of a dictionary need the entries and not the text of each row, which is far above the limit.
void LongEntriesStayEncoded() {
  constexpr int64_t kRows = 32769;
  const std::string text(2048, 'y'), other(2048, 'a');
  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> s, f, t;
  Lines third, fourth;
  for (int64_t i = 0; i < kRows; ++i) {
    ids.push_back(i), f.emplace_back("keep");
    s.push_back(i % 3 == 0 ? std::optional(text) : i % 3 == 1 ? std::optional<std::string>("other") : std::nullopt);
    t.push_back(i % 4 == 0 ? std::optional(other) : i % 4 == 1 ? std::optional<std::string>("ab") : i % 4 == 2 ? std::optional<std::string>("") : std::nullopt);
    if (i % 3 == 0) third.push_back(std::to_string(i));
    if (i % 4 == 0) fourth.push_back(std::to_string(i));
  }
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    Session session(MakeTestRuntime({.cpu_threads = 1}), 3 << 20);
    session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile({Integers("id", ids), Texts("s", s, Coding::Dictionary, true), Texts("f", f, coding), Texts("t", t, Coding::Dictionary, true)}))}));
    CHECK(Rows(session.Sql("SELECT id FROM t WHERE s = '" + text + "' AND f LIKE 'k%'").Collect({.max_contexts = 1})) == third);
    // Two conditions on one column.
    CHECK(Rows(session.Sql("SELECT id FROM t WHERE t LIKE 'a%' AND NOT (t LIKE '%b')").Collect({.max_contexts = 1})) == fourth);
  }
}

// A page that is small in the file counts with all that it decompresses to.
void DecodedPagesCountTowardTheLimit() {
  const std::vector<int64_t> ones(262144, 1);
  for (const auto codec : {Codec::ZSTD, Codec::SNAPPY, Codec::LZ4_RAW, Codec::GZIP}) {
    const auto file = MakeFile({Integers("x", ones)}, {.codec = codec});
    CHECK(file->size() < 512 * 1024);
    const auto runtime = MakeTestRuntime({.memory_limit = 2 << 20});
    Session session(runtime, 1 << 20);
    session.RegisterQuery("t", ScanParquet(session, {InMemory(file)}));
    Fails(ErrorCode::ResourceLimit, [&] { session.Sql("SELECT sum(x) AS s FROM t").Collect({.max_contexts = 1}); });
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  }
}
}  // namespace

int main() {
  RUN(EveryCondition());
  RUN(LengthsAreNoPartOfAText());
  RUN(LongEntriesStayEncoded());
  RUN(DecodedPagesCountTowardTheLimit());
}
