// SPDX-License-Identifier: MIT
// Filters over files. A scan can answer them for each entry of a dictionary, or for a page or a row group from what the footer
// says about it. Every query here runs over a file and over the same rows in memory, which SQL makes without any file.
#include <functional>

#include "parquet_answers.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
// --- Pages and row groups without an entry that passes. ---

struct Kind {
  const char* name;
  const char* value;                       // Of n, a number from 0 to 20 or NULL.
  std::function<std::string(int)> literal;  // The same for one number.
};
std::string Two(int n) { return (n < 10 ? "0" : "") + std::to_string(n); }
const Kind kKinds[] = {
    {"TINYINT", "CAST(n AS TINYINT)", [](int n) { return std::to_string(n); }},
    {"USMALLINT", "CAST(n AS USMALLINT)", [](int n) { return std::to_string(n); }},
    {"INTEGER", "CAST(n AS INTEGER)", [](int n) { return std::to_string(n); }},
    {"BIGINT", "n * 1000000000000", [](int n) { return std::to_string(n) + "000000000000"; }},
    {"UBIGINT", "CAST('9223372036854775808' AS UBIGINT) + CAST(n AS UBIGINT)",
     [](int n) { return "CAST('" + std::to_string((uint64_t{1} << 63) + static_cast<uint64_t>(n)) + "' AS UBIGINT)"; }},
    {"FLOAT", "CAST(n / 2.0 AS FLOAT)", [](int n) { return std::to_string(n / 2) + (n % 2 ? ".5" : ".0"); }},
    {"DOUBLE", "n / 8.0", [](int n) { return std::to_string(n / 8.0); }},
    {"DATE", "DATE '2020-01-01' + CAST(n AS INTEGER)", [](int n) { return "DATE '2020-01-" + Two(n + 1) + "'"; }},
    {"TIMESTAMP", "make_timestamp(2020, 1, 1, n, 0, 0)", [](int n) { return "TIMESTAMP '2020-01-01 " + Two(n) + ":00:00'"; }},
    {"DECIMAL(9, 2)", "CAST(n * 0.25 AS DECIMAL(9, 2))", [](int n) { return std::to_string(n / 4) + "." + Two(n % 4 * 25); }},
    {"DECIMAL(15, 2)", "CAST(n * 1000000000 AS DECIMAL(15, 2))", [](int n) { return std::to_string(n) + "000000000.00"; }},
    {"DECIMAL(30, 2)", "CAST(CAST(n AS DECIMAL(4, 0)) * 100000000000000000000 AS DECIMAL(30, 2))",
     [](int n) { return "CAST('" + std::to_string(n) + "00000000000000000000' AS DECIMAL(30, 2))"; }},
    {"VARCHAR", "'v' || lpad(CAST(n AS VARCHAR), 2, '0')", [](int n) { return "'v" + Two(n) + "'"; }},
};

void PagesWithoutAMatch(const Kind& kind) {
  // Every row group spans 0 to 20, so its bounds exclude nothing between. Group g also holds the odd numbers up to 2g + 1, and
  // 12 comes last in group 3 only.
  const auto rows = Make(std::string("SELECT i, ") + kind.value + " AS v, (i // 70) % 4 * 10 AS w, 't' || i % 17 AS t FROM (SELECT i, CASE WHEN r % 9 = 4 THEN NULL WHEN g = 3 AND r > 360 "
                         "THEN 12 WHEN k = 0 THEN 0 WHEN k = 1 THEN 20 ELSE 2 * k - 3 END AS n FROM (SELECT i, i // 400 AS g, i % 400 AS r, "
                         "i % 400 * 11 % (i // 400 + 3) AS k FROM range(2000) AS q(i)) AS a) AS b ORDER BY i");
  const auto v = kind.literal;
  Lines filters = {
      "v = " + v(12), "v = " + v(14), "v = " + v(7), "v IN (" + v(9) + ", " + v(12) + ")",
      // Few rows are left when the list is tested, so it is tested for each of them.
      "v IN (" + v(9) + ", " + v(12) + ") AND i BETWEEN 1590 AND 1595", "v > " + v(6) + " AND v < " + v(9), "v = " + v(7) + " AND i % 5 <> 2",
      "w = 20 AND v = " + v(5), "w = 5 OR v = " + v(12), "w = 15 AND v = " + v(0), "v = " + v(5) + " AND t LIKE '%1%' AND w > 0",
      // These keep rows with NULL, which no entry of a dictionary stands for.
      "coalesce(v, " + v(12) + ") = " + v(12), "v IS NULL OR v = " + v(14), "v IS NOT NULL AND v <> " + v(0)};
  if (kind.name == std::string("VARCHAR")) filters.insert(filters.end(), {"v LIKE '%12%' AND t NOT LIKE '%3%'", "t LIKE '%7' AND v LIKE '%7'", "t LIKE 't1%' AND v = 'v12'", "v IN ('v09', NULL)"});
  Lines queries;
  for (const auto& filter : filters)
    for (const std::string& query : Lines{"SELECT i, v, t FROM {} WHERE " + filter + " ORDER BY i", "SELECT count(*) AS n, sum(w) AS s, max(v) AS m FROM {} WHERE " + filter,
                                    "SELECT i, t FROM {} WHERE " + filter + " ORDER BY w DESC, i LIMIT 7", "SELECT v, i FROM {} WHERE " + filter + " ORDER BY v, i LIMIT 7"})
      queries.push_back(query);
  const Answers answers(rows, std::move(queries));
  for (const auto& [name, coding] : {std::pair{"a dictionary", Coding::Dictionary}, {"a dictionary that ends early", Coding::EndsEarly}, {"plain", Coding::Plain}}) {
    // Decimals are byte arrays with the first version of pages, and integers with the second one if they have few digits.
    for (const bool version_2 : {false, true}) {
      auto columns = PagesOf(rows, {.coding = coding, .decimals_as_integers = version_2, .statistics = true});
      for (size_t c = 0; c < columns.size(); ++c) columns[c].page_rows = 30 + 20 * c;
      const auto file = MakeFile(columns, {.group_rows = 400, .version_2 = version_2});
      answers.Check(std::string(kind.name) + ", " + name + (version_2 ? ", version 2" : ""), {file}, version_2 ? 3 : 1);
    }
  }
  answers.Check(std::string(kind.name) + ", an index", {Indexed(rows, 400, 30)}, 3);
}

// --- Filters on one text, which are tested once for each entry. ---

void EntriesOfTexts() {
  // Row groups differ in their entries, and one value is there only once.
  const auto rows = [] {
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    const auto texts = session.Sql("SELECT i, CASE WHEN i % 13 = 5 THEN NULL WHEN i = 777 THEN 'k-é' WHEN i % 50 = 9 THEN '' ELSE 'k-' || lpad(CAST((i * 7 + i // 400) % 45 AS VARCHAR), 2, '0') "
                                   "|| CASE WHEN i % 4 = 0 THEN 'x' ELSE '' END END AS s, 'u' || i % 61 AS u FROM range(1500) AS q(i) ORDER BY i");
    return texts.Select({Col("i"), Col("s"), Col("u").Cast(Type::LargeUtf8()).Alias("u")}).Collect();
  }();
  Lines queries;
  for (const std::string filter : {
           "substr(s, 3, 2) = '07'", "upper(s) LIKE 'K_1%'", "length(s) > 5", "s || '!' <> 'k-10!'", "substr(s, 3) IN ('01', '20', '33') OR s = 'k-é'",
           // NULL is no entry, and each of these keeps its rows.
           "coalesce(s, 'none') = 'none'", "s IS NULL", "s IS NULL OR s LIKE '%3%'", "CASE WHEN s IS NULL THEN true ELSE s > 'k-4' END", "NOT (length(s) > 3 AND s IS NOT NULL)",
           // Before and after filters on other columns and on the same one.
           "i > 700 AND substr(s, 3, 1) = '2'", "s <> 'k-11' AND substr(s, 4, 1) = '1' AND i % 3 = 0", "s LIKE '%1%' AND coalesce(substr(s, 4, 1), '') <> '1'",
           "substr(s, 3, 1) = '1' AND substr(u, 2, 1) = '4'", "i IN (3, 40, 900, 901, 1400) AND lower(u) <> 'u3'",
           // This one also bounds the sort key of a top-k.
           "i > 100 AND (s IS NULL OR s LIKE '%3%')",
           // A filter over both columns keeps them as text.
           "substr(s, 3, 1) = substr(u, 2, 1)", "substr(s, 3, 1) = '2' AND s > u", "length(s) < 0",
           // Patterns and lists on the text as it is.
           "s = ''", "s <> ''", "s LIKE 'k-_1%'", "s LIKE 'k!-1_' ESCAPE '!'", "s NOT LIKE '%x' AND s <> ''", "s ILIKE 'K-É'", "regexp_matches(s, '^k-.*x$')", "s IN ('k-01', 'k-é', '', NULL)", "s NOT IN ('k-01', NULL)"})
    for (const std::string& query : Lines{"SELECT i FROM {} WHERE " + filter + " ORDER BY i", "SELECT i, s, u FROM {} WHERE " + filter + " ORDER BY i",
                                    "SELECT count(*) AS n, min(s) AS a, sum(octet_length(s)) AS b FROM {} WHERE " + filter,
                                    // The scan returns lengths and no text.
                                    "SELECT i, octet_length(s) AS n, octet_length(u) AS m FROM {} WHERE " + filter + " ORDER BY i",
                                    "SELECT s, count(*) AS c FROM {} WHERE " + filter + " GROUP BY s ORDER BY s NULLS FIRST", "SELECT s, i FROM {} WHERE " + filter + " ORDER BY i DESC LIMIT 6"})
      queries.push_back(query);
  const Answers answers(rows, std::move(queries));
  for (const auto& [name, s, u] : {std::tuple{"dictionaries", Coding::Dictionary, Coding::Dictionary}, {"dictionaries that end early", Coding::EndsEarly, Coding::EndsEarly},
                                   {"plain", Coding::Plain, Coding::Plain}, {"deltas", Coding::DeltaBytes, Coding::DeltaLength}}) {
    auto columns = PagesOf(rows, {.statistics = true, .required = {"u"}});
    columns[1].coding = s, columns[1].page_rows = 40;
    columns[2].coding = u, columns[2].page_rows = 60;
    for (const bool version_2 : {false, true}) {
      const auto file = MakeFile(columns, {.group_rows = 400, .page_rows = 30, .version_2 = version_2, .arrow = rows.schema()});
      answers.Check(name, {file}, version_2 ? 3 : 1);
    }
  }
  for (const size_t threads : {1, 3}) answers.Check("an index", {Indexed(rows, 400, 30)}, threads);
}

// --- Texts and numbers that are stored as differences. ---

// Texts without a length between them. Neighbors spell "google" across their border, also with an empty text or a NULL between them.
void NeighborsThatSpellAWord() {
  const std::string cycle = "'goo', 'gle', '', 'google', 'xgoo', NULL, 'gle.org', 'a google b google', 'goog', NULL, 'le', "
                            "'https://www.example.org/a/long/path/that/does/not/fit/in/one/vector/google', 'GOOGLE', 'ogoogl', 'e'";
  Lines queries;
  for (const std::string filter : {"s LIKE '%google%'", "s NOT LIKE '%google%'", "s LIKE 'goo%'", "s LIKE '%gle'", "s = ''", "s <> ''", "s = 'google'", "s IN ('gle', 'goog', 'absent')",
                                   "s LIKE '%google%' AND s <> 'google'", "s = 'absent'"})
    for (const std::string& query : Lines{"SELECT count(*) AS n FROM {} WHERE " + filter, "SELECT i, other FROM {} WHERE " + filter + " ORDER BY i", "SELECT s, i FROM {} WHERE " + filter + " ORDER BY i",
                                    // The second filter starts from the rows that the first one leaves.
                                    "SELECT s, i FROM {} WHERE other LIKE '%7%' AND " + filter + " ORDER BY i"})
      queries.push_back(query);
  for (const bool nulls : {false, true}) {
    // The 15 values are an odd number, and so are the 13 without NULL. So each comes at every place of a word of 64 rows.
    const auto rows = [&] {
      Session session(MakeTestRuntime({.cpu_threads = 1}));
      return session.Sql("SELECT row_number() OVER (ORDER BY i) - 1 AS i, s, 'payload ' || i * 7919 AS other FROM (SELECT i, [" + cycle + "][1 + i % 15] AS s FROM range(1200) AS q(i)) AS a" +
                         (nulls ? "" : " WHERE s IS NOT NULL") + " ORDER BY i").Collect();
    }();
    const Answers answers(rows, queries);
    for (const auto coding : {Coding::DeltaLength, Coding::DeltaBytes})
      for (const bool version_2 : {false, true}) {
        auto columns = PagesOf(rows, {.coding = coding, .required = nulls ? Lines{"i"} : Lines{"i", "s"}});
        // Pages of three sizes end at different rows, so one batch has parts of several.
        columns[0].coding = Coding::Plain;
        for (size_t c = 0; c < 3; ++c) columns[c].page_rows = std::array{250, 97, 37}[c];
        answers.Check(coding == Coding::DeltaLength ? "lengths" : "prefixes", {MakeFile(columns, {.version_2 = version_2})}, version_2 ? 3 : 1);
        answers.Check("one page", {MakeFile(PagesOf(rows, {.coding = coding}), {.version_2 = version_2})}, 1);
      }
  }
}

// Few and many rows on both sides of the blocks that a reader takes at once. Neighbors are far apart, so their differences are wide.
void SelectedRowsOfDeltas() {
  const auto rows = Make("SELECT i, CASE WHEN i % 7 = 2 THEN NULL ELSE CAST(n AS INTEGER) END AS a, n * 4000000007 AS b, DATE '1970-01-01' + CAST(n % 40000 AS INTEGER) AS day, CAST(n AS DECIMAL(12, 2)) AS price, "
                         "lpad(CAST(i AS VARCHAR), 60, '0') AS s, CAST(i IN (0, 1023, 1024, 1025, 2047, 2048, 4095, 4096, 4999) AS BIGINT) AS edges, CAST(i = 4500 AS BIGINT) AS late, CAST(i % 611 = 7 AS BIGINT) AS few, "
                         "i % 2 AS half, CAST(i NOT IN (3, 1024, 3000) AS BIGINT) AS most, CAST(i % 7 = 2 AS BIGINT) AS nulls, 0 AS none "
                         "FROM (SELECT i, (i * 2654435761) % 2147483648 - 1073741824 AS n FROM range(5000) AS q(i)) AS x ORDER BY i");
  Lines queries;
  for (const std::string column : {"edges", "late", "few", "half", "most", "nulls", "none"}) queries.push_back("SELECT a, b, day, price, s FROM {} WHERE " + column + " = 1 ORDER BY i");
  const Answers answers(rows, std::move(queries));
  for (const auto coding : {Coding::Deltas, Coding::WideDeltas})
    for (const size_t page_rows : {size_t{3001}, SIZE_MAX}) {
      auto columns = PagesOf(rows, {.decimals_as_integers = true});
      for (size_t c = 1; c < 5; ++c) columns[c].coding = coding, columns[c].page_rows = page_rows;
      // Shorter pages of the text, so that a page of numbers is read in several parts. With one page for each column, all rows are read
      // at once, and whole blocks are passed over.
      if (page_rows < rows.num_rows()) columns[5].page_rows = 480;
      answers.Check(coding == Coding::Deltas ? "narrow differences" : "wide differences", {MakeFile(columns)}, 2);
    }
}

// --- Filters that the footer settles for a whole row group. The scan still tests them where a range begins and ends. ---

void SettledRowGroups() {
  const auto rows = Make("SELECT i AS id, TIMESTAMP '2024-01-01 00:00:00' + INTERVAL '0' MINUTE AS origin, make_timestamp(2024, 1, 1 + i // 1440, i // 60 % 24, i % 60, 0) AS ts, "
                         "DATE '2024-01-01' + CAST(i // 48 AS INTEGER) AS day, CAST(i - 3000 AS INTEGER) AS seq, CAST('9223372036854775808' AS UBIGINT) + CAST(i AS UBIGINT) AS big, "
                         "CAST(i // 10 AS DECIMAL(12, 2)) AS price, CAST('10000000000000000000000000' AS DECIMAL(30, 0)) + CAST(i AS DECIMAL(5, 0)) AS w, "
                         "CASE WHEN i >= 1000 AND i < 1500 AND i % 7 = 0 THEN NULL ELSE i END AS holes, CAST(i // 60 AS SMALLINT) AS small, "
                         "CASE WHEN i = 2700 THEN 'nan'::DOUBLE ELSE i / 10.0 END AS ratio, substr('abc', 1 + i % 3, 1) AS kind, i * 7919 % 1001 AS value FROM range(6000) AS q(i) ORDER BY i");
  Lines queries;
  // Each cuts through a row group at one end at least.
  for (const std::string range : {"ts >= TIMESTAMP '2024-01-01 12:00:00' AND ts < TIMESTAMP '2024-01-04 01:00:00'", "ts > TIMESTAMP '2024-01-02 00:00:00'",
                                  "day BETWEEN DATE '2024-01-20' AND DATE '2024-04-01'", "seq > -2700 AND seq <= 2100", "seq <> 1234", "big >= CAST('9223372036854776500' AS UBIGINT)",
                                  "price < 555.5", "w >= CAST('10000000000000000000000700' AS DECIMAL(30, 0))", "holes > 700", "holes IS NOT NULL", "small >= 11 AND small < 90",
                                  "ratio > 70", "id NOT IN (17, 5000)", "NOT (seq BETWEEN 100 AND 200)", "id >= 700 OR id < 10"})
    for (const std::string more : {"", " AND kind = 'b'", " AND value < 300", " AND seq % 3 = 0 AND kind <> 'a'"})
      for (const std::string& query : Lines{"SELECT count(*) AS n, sum(value) AS v, min(kind) AS k FROM {} WHERE " + range + more,
                                      "SELECT value, kind FROM {} WHERE " + range + more + " ORDER BY id, value LIMIT 700",
                                      "SELECT kind, count(*) AS n, max(value) AS m FROM {} WHERE " + range + more + " GROUP BY kind ORDER BY kind",
                                      "SELECT id, ts, price, seq FROM {} WHERE " + range + more + " ORDER BY id LIMIT 300"})
        queries.push_back(query);
  // Different row groups settle each of two conditions, and other stages take the rows.
  const std::string keys = "(SELECT range * 13 AS k FROM range(462)) AS keys", where = " WHERE seq > -2700 AND seq < 2100";
  for (const std::string condition : {"seq > -2700 AND ts < TIMESTAMP '2024-01-03 12:00:00' AND w > CAST('10000000000000000000000100' AS DECIMAL(30, 0))", "seq < -2300 OR price > 100",
                                      "(seq < -2300 OR price > 100) AND seq <> 40", "holes >= 0 AND holes < 5500 AND id < 5300"})
    queries.push_back("SELECT sum(value) AS v, count(*) AS n FROM {} WHERE " + condition);
  for (const std::string& query : Lines{"SELECT sum(value) AS v, count(*) AS n FROM {} JOIN " + keys + " ON id = k" + where, "SELECT sum(value) AS v, count(*) AS n FROM {} JOIN " + keys + " ON id = k WHERE id > 620 AND id < 5100",
                                  "SELECT * FROM {}" + where + " ORDER BY value DESC, id LIMIT 20", "SELECT id, value FROM {}" + where + " ORDER BY seq DESC, id LIMIT 5",
                                  "SELECT id, seq, ts, price FROM {}" + where + " AND ts > TIMESTAMP '2024-01-01 03:00:00' ORDER BY id, ts", "SELECT sum(seq) AS s, max(price) AS p FROM {}" + where + " AND price > 20",
                                  // The scan tests the keys of the subquery itself, on a column that it does not deliver.
                                  "SELECT sum(value) AS v, count(*) AS n FROM {} WHERE id IN (SELECT k FROM " + keys + ") AND id > 620 AND id < 5100", "SELECT sum(value) AS v FROM {} WHERE id IN (SELECT k FROM " + keys + " WHERE k % 5 = 0) AND id >= 0",
                                  "SELECT sum(value) AS v FROM {} WHERE id NOT IN (SELECT k FROM " + keys + ") AND id >= 100", "SELECT id FROM {}" + where + " ORDER BY id LIMIT 10 OFFSET 1000", "SELECT count(DISTINCT value) AS n FROM {}" + where})
    queries.push_back(query);
  const auto file = [&](bool integers) { return MakeFile(PagesOf(rows, {.decimals_as_integers = integers, .statistics = true}), {.group_rows = 500}); };
  const Answers once(rows, queries), twice(rows, queries, "(SELECT * FROM rows UNION ALL SELECT * FROM rows) AS both_files");
  once.Check("plain", {file(false)}, 4);
  once.Check("an index", {Indexed(rows, 500, 50)}, 4);
  once.Check("one row group", {Indexed(rows, 6000, 50)}, 4);
  // The files store the decimals in different ways.
  twice.Check("two files", {file(true), file(false)}, 4);
}

// The column of a filter is read only in the row groups at the ends of its range, and the profile counts all rows all the same.
void OnlyTheEndsOfARangeAreRead() {
  const auto rows = Make("SELECT i AS id, i - 3000 AS seq, CASE WHEN i >= 1000 AND i < 1500 AND i % 7 = 0 THEN NULL ELSE i END AS holes, CAST(i // 10 AS DECIMAL(12, 2)) AS price, i * 7919 % 1001 AS value FROM range(6000) AS q(i) ORDER BY i");
  Session session(MakeTestRuntime({.cpu_threads = 4}));
  session.RegisterTable("rows", rows);
  session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile(PagesOf(rows, {.statistics = true}), {.group_rows = 500}))}));
  for (const auto& [condition, read, ends] : {std::tuple<std::string, uint64_t, uint64_t>{"seq > -2700 AND seq < 2100", 11, 2}, {"id > 1440", 10, 1}, {"holes > 700", 11, 2},  // One of the two has a NULL.
                                              {"price < 555.5", 12, 1}, {"seq > -2700 AND id < 4380", 9, 2}}) {
    const auto got = session.Sql("SELECT sum(value) AS v FROM t WHERE " + condition).Collect({.profile = true});
    CHECK(Exact(got) == Exact(session.Sql("SELECT sum(value) AS v FROM rows WHERE " + condition).Collect()));
    uint64_t pages = 0, kept = 0;
    const auto profile = got.profile();
    for (const auto& op : profile->operators) {
      if (op.name == "ParquetScan") pages += op.pages_total - op.pages_pruned;
      if (op.name != "Filter") continue;
      CHECK(op.rows_in <= rows.num_rows());
      kept = op.rows_out;
    }
    CHECK(pages == read + ends);
    CHECK(Exact(session.Sql("SELECT count(*) AS n FROM rows WHERE " + condition).Collect()) == Exact(session.Sql("SELECT CAST(" + std::to_string(kept) + " AS BIGINT) AS n").Collect()));
  }
}

// Conditions that the statistics settle: one that holds for every row, or for none. Also for the first characters of a text.
void SettledConditions() {
  const auto rows = Make("SELECT i AS id, 'Clerk#' || lpad(CAST(1 + i * 7919 % 999 AS VARCHAR), 9, '0') AS clerk, 'é😀' || i // 250 || '-' || substr('abc', 1 + i * 31 % 3, 1) AS city, "
                         "10 + i // 250 || '-' || i * 37 % 100 AS code, CASE i * 13 % 9 WHEN 0 THEN '' WHEN 1 THEN 'a' WHEN 2 THEN 'ab' WHEN 3 THEN 'abc' WHEN 4 THEN 'abd' WHEN 5 THEN 'é' "
                         "WHEN 6 THEN 'éa' WHEN 7 THEN '😀' ELSE 'zz' END AS mixed, CASE WHEN i * 17 % 10 = 0 THEN NULL ELSE 'x' || i * 7 % 10 END AS holes, 'c' || i // 250 % 2 AS one, "
                         "DATE '2020-01-01' + CAST(i // 10 AS INTEGER) AS day, CAST(100 + i * 7919 % 801 AS DECIMAL(9, 2)) AS price, "
                         "CASE WHEN i = 700 THEN 'nan'::DOUBLE ELSE i * 7919 % 1000 / 1000.0 END AS ratio, i >= 0 AS flag FROM range(2000) AS q(i) ORDER BY i");
  Lines queries;
  for (const std::string condition : {
           // Every row meets these.
           "substr(clerk, 7, 3) = '000'", "substr(clerk, 1, 5) = 'Clerk'", "substr(clerk, 1, 6) IN ('x', 'Clerk#')", "left(clerk, 5) = 'Clerk'", "left(clerk, 5) <> 'clerk'",
           "clerk LIKE 'Clerk#%'", "starts_with(clerk, 'Clerk')", "clerk >= 'Clerk'", "clerk BETWEEN 'A' AND 'D'", "substr(clerk, 3, 2) BETWEEN 'aa' AND 'zz'", "substr(city, 1, 2) = 'é😀'",
           "substr(city, 2, 1) = '😀'", "substring(clerk FROM 1 FOR 1) = 'C'", "clerk IS NOT NULL", "id >= 0", "id < 2000", "-1 < id", "id <> 5000", "NOT id = 5000", "id >= 0 AND clerk > 'A'",
           "id < 100 OR id >= 100 OR id < 9999", "one IN ('c0', 'c1', 'c2')", "day >= DATE '2020-01-01'", "day BETWEEN DATE '2020-01-01' AND DATE '2020-12-31'", "price > 99.5", "price <> 1000",
           "NOT (id < 0)", "clerk NOT LIKE 'D%'", "substr(clerk, 1, 0) = ''", "left(clerk, 0) = ''",
           // No row meets these.
           "substr(clerk, 7, 3) = '001'", "left(clerk, 2) = 'cl'", "substr(clerk, 7, 3) IN ('1', '01')", "clerk NOT LIKE 'Clerk%'", "NOT starts_with(clerk, 'C')", "substr(city, 2, 1) = 'é'",
           "one NOT IN ('c0', 'c1')", "substr(clerk, 1, 5) < 'Clerk'", "left(code, 2) = '19'", "left(code, 1) > '1'",
           // Some rows meet these, or none does for a reason that the statistics cannot tell.
           "substr(clerk, 7, 7) = '0000001'", "substr(clerk, 10, 1) = '0'", "substr(clerk, 0, 4) = 'Cle'", "substr(clerk, -3, 1) = '0'", "substr(clerk, 8, -2) = '#0'",
           "left(clerk, -3) = 'Clerk#000000'", "right(clerk, 1) = '0'", "left(code, 2) = '12'", "substr(code, 1, 2) IN ('11', '16')", "substr(code, 2, 1) = '3'", "substr(code, 3, 1) = '-'",
           "substr(code, 4) = '7'", "substr(mixed, 1, 1) = 'a'", "substr(mixed, 2, 1) = 'b'", "substr(mixed, 2, 1) = ''", "left(mixed, 1) <> 'é'", "left(mixed, 1) >= 'é'",
           "substr(mixed, 1, 2) < 'ab'", "holes LIKE 'x%'", "holes >= 'x'", "holes IS NOT NULL", "NOT (holes < 'x')", "left(holes, 1) = 'x'", "left(holes, 1) <> 'y'",
           "substr(holes, 1, 1) IN ('x')", "holes NOT LIKE 'x%'", "left(one, 2) = 'c1'", "one IN ('c1')", "one NOT IN ('c1')", "one <> 'c0'", "NOT (one IN ('c0', NULL))", "one NOT IN ('c0', NULL)",
           "one NOT IN ('z', NULL)", "one IN ('c0', 'c1', NULL)", "id NOT IN (-1, NULL)", "id NOT BETWEEN 5000 AND NULL", "id NOT BETWEEN NULL AND 9999", "clerk NOT BETWEEN NULL AND 'z'",
           "id NOT BETWEEN NULL AND NULL", "id BETWEEN 0 AND NULL", "id >= 0 OR id > NULL", "ratio < 2", "ratio >= 0", "NOT (ratio > 1)", "ratio <= 'NaN'::DOUBLE", "day < DATE '2020-03-01'",
           "day >= DATE '2020-02-01' AND day < DATE '2020-05-01'", "id BETWEEN 300 AND 1200", "id BETWEEN SYMMETRIC 1999 AND 0", "id = NULL", "id <> NULL", "clerk > NULL", "flag", "NOT flag",
           "id >= 0 AND holes = 'x3'", "id >= 0 OR holes = 'x3'", "substr(clerk, 1, 5) = one", "id % 7 = 0 AND id >= 0", "substr(clerk, id, 1) = 'k'", "upper(left(clerk, 2)) = 'CL'"})
    for (const std::string& query : Lines{"SELECT id, clerk, mixed FROM {} WHERE " + condition + " ORDER BY id",
                                    "SELECT count(*) AS n, min(id) AS a, max(city) AS b, sum(price) AS c FROM {} WHERE " + condition,
                                    "SELECT one, count(*) AS n FROM {} WHERE " + condition + " AND id % 3 = 1 GROUP BY one ORDER BY one"})
      queries.push_back(query);
  const Answers answers(rows, std::move(queries));
  for (const bool statistics : {false, true})
    answers.Check(statistics ? "statistics" : "no statistics",
                  {MakeFile(PagesOf(rows, {.coding = Coding::Dictionary, .statistics = statistics, .required = {"id"}}), {.group_rows = 250, .page_rows = 100})}, statistics ? 4 : 1);
  auto plain = PagesOf(rows, {.statistics = true, .required = {"id"}});
  answers.Check("plain", {MakeFile(plain, {.group_rows = 250, .page_rows = 20})}, 3);
  answers.Check("an index", {Indexed(rows, 250, 20)}, 4);
}
}  // namespace

int main() {
  for (const auto& kind : kKinds) RUN(PagesWithoutAMatch(kind));
  RUN(EntriesOfTexts());
  RUN(NeighborsThatSpellAWord());
  RUN(SelectedRowsOfDeltas());
  RUN(SettledRowGroups());
  RUN(OnlyTheEndsOfARangeAreRead());
  RUN(SettledConditions());
}
