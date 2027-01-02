// SPDX-License-Identifier: MIT
// Join build-side coded text dictionaries and counted-only text outputs:
// duplicate build texts, NULLs in LEFT/RIGHT/FULL/CROSS joins, multi-batch builds,
// spill safety (no coded column reaches disk), non-aggregate consumers, and texts
// that go through several joins.
#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "join.h"
#include "memory.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "scan.h"
#include "show_row.h"
#include "spill.h"
#include "string_ops_view.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-coded-text");
};

using GroupRow = std::pair<std::optional<std::string>, int64_t>;

std::map<std::optional<std::string>, int64_t> CollectTextSums(const Table& table) {
  std::map<std::optional<std::string>, int64_t> out;
  for (const auto& batch : table.batches()) {
    const auto cols = Columns(batch);
    CHECK(!Dictionary(cols[0]));
    const StringColumnView names(cols[0]);
    const auto* vals = reinterpret_cast<const int64_t*>(cols[1].values.data()) + cols[1].offset;
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto sv = names.Get(r);
      std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
      auto [it, inserted] = out.emplace(std::move(key), vals[r]);
      CHECK(inserted);
    }
  }
  return out;
}

int64_t CollectScalarInt(const Table& table) {
  int64_t total = 0;
  uint64_t rows = 0;
  for (const auto& batch : table.batches()) {
    const auto cols = Columns(batch);
    const auto* vals = reinterpret_cast<const int64_t*>(cols[0].values.data()) + cols[0].offset;
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      total += vals[r];
      ++rows;
    }
  }
  CHECK(rows == 1u);
  return total;
}

void SpillWriterRejectsCodedColumn() {
  Directory dir;
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->spill = std::make_shared<SpillDirectory>(dir.path);
  auto budget = std::make_shared<QueryBudget>(ledger, 16ULL << 20);
  const Schema schema{{Field{"k", Type::Utf8, true}}};

  Column dict_texts = MakeStrings(budget, 2, 4, [](size_t i) -> StringValue {
    return i == 0 ? std::string_view("alpha") : std::string_view("beta");
  });
  auto dict = NestedColumns::MakeDictionary(budget, Type::Utf8, 2, std::move(dict_texts));
  auto codes = MutableBuffer::Allocate(budget, 2 * sizeof(uint32_t));
  auto* dst = reinterpret_cast<uint32_t*>(codes.data());
  dst[0] = 0;
  dst[1] = 1;
  Column coded(std::move(codes).Freeze(), {});
  coded.children = std::move(dict);
  const auto batch = MakeSinkBatch(budget, schema, 2, {&coded, 1});

  SpillFile file(ledger);
  bool threw = false;
  try {
    SpillWriter::Write(file, batch, budget);
  } catch (const EngineError& e) {
    threw = e.code() == ErrorCode::Internal;
  }
  CHECK(threw);
}

void SpilledJoinWritesNoCodedColumns() {
  Directory dir;
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 2;
  opts.memory_limit = 64ULL << 20;
  opts.spill_directory = dir.path;
  opts.max_spill_bytes = 256ULL << 20;
  auto runtime = Runtime::Make(opts);
  Session session(runtime, 32ULL << 20);

  // Large enough build table with duplicate texts + NULLs to force GraceJoin spill under a tight limit.
  session.Execute(
      "CREATE TABLE build_t AS "
      "SELECT range::INTEGER AS id, "
      "  CASE WHEN range % 11 = 0 THEN NULL ELSE 'grp_' || (range % 7) || '_' || repeat('x', 96) END AS name "
      "FROM range(30000)");
  session.Execute(
      "CREATE TABLE probe_t AS "
      "SELECT (range * 13 % 35000)::INTEGER AS k, (range % 17)::BIGINT AS v "
      "FROM range(40000)");

  const std::string sql =
      "SELECT b.name, sum(p.v) FROM probe_t p LEFT JOIN build_t b ON p.k = b.id GROUP BY 1";
  const auto expected = CollectTextSums(session.Sql(sql).Collect());

  // Force join spill with a tight working memory limit; SpillWriter::Write throws if any coded column reaches disk.
  ExecutionOptions tight;
  tight.memory_limit = 512ULL << 10;
  tight.profile = true;
  auto stream = session.Sql(sql).Stream(tight);
  std::map<std::optional<std::string>, int64_t> spilled;
  while (auto batch = stream.Next()) {
    const auto cols = Columns(*batch);
    CHECK(!Dictionary(cols[0]));
    const StringColumnView names(cols[0]);
    const auto* vals = reinterpret_cast<const int64_t*>(cols[1].values.data()) + cols[1].offset;
    for (uint64_t r = 0; r < batch->num_rows(); ++r) {
      const auto sv = names.Get(r);
      std::optional<std::string> key = sv ? std::optional<std::string>(*sv) : std::nullopt;
      auto [it, inserted] = spilled.emplace(std::move(key), vals[r]);
      CHECK(inserted);
    }
  }
  const auto& profile = stream.profile();
  CHECK(profile.has_value());
  uint64_t join_spilled = 0;
  for (const auto& op : profile->operators)
    if (op.name == "HashJoin") join_spilled += op.spill_bytes_written;
  CHECK(join_spilled > 0);
  CHECK(spilled == expected);
}

void DuplicateTextsNullsAndJoinTypes() {
  RuntimeOptions opts;
  opts.cpu_threads = 4;
  auto runtime = Runtime::Make(opts);
  Session session(runtime);

  // Multi-batch build side (> 32768 rows? Use 200 rows split across explicit batches below, and also 265-zone table).
  session.Execute(
      "CREATE TABLE z AS "
      "SELECT range::INTEGER AS id, "
      "  CASE WHEN range % 10 = 0 THEN NULL ELSE 'borough_' || (range % 8) END AS name, "
      "  CASE WHEN range % 6 = 0 THEN NULL ELSE 'tag_' || (range % 5) END AS other "
      "FROM range(265)");
  session.Execute(
      "CREATE TABLE f AS "
      "SELECT (range * 37 % 310)::INTEGER AS k, (range % 19)::BIGINT AS v "
      "FROM range(8000)");

  // Reference via non-coded expression (coalesce forces plain text in ConsumerTextUsage).
  const auto check_join = [&](const std::string& join_kw) {
    const std::string coded_sql =
        "SELECT z.name, sum(f.v) FROM f " + join_kw + " z ON f.k = z.id GROUP BY 1";
    const std::string ref_sql =
        "SELECT CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END, sum(f.v) "
        "FROM f " + join_kw + " z ON f.k = z.id GROUP BY 1";
    const auto got = CollectTextSums(session.Sql(coded_sql).Collect());
    const auto want = CollectTextSums(session.Sql(ref_sql).Collect());
    CHECK(got == want);

    // Grouping by z.name while also counting z.name and z.other (coded + counted simultaneously).
    const std::string count_both_sql =
        "SELECT z.name, count(z.name) + count(z.other) FROM f " + join_kw + " z ON f.k = z.id GROUP BY 1";
    const std::string count_both_ref =
        "SELECT CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END, "
        "  count(CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END) + "
        "  count(CASE WHEN z.other IS NULL THEN NULL ELSE z.other || '' END) "
        "FROM f " + join_kw + " z ON f.k = z.id GROUP BY 1";
    CHECK(CollectTextSums(session.Sql(count_both_sql).Collect()) ==
          CollectTextSums(session.Sql(count_both_ref).Collect()));

    // Counted-only text (no grouping key on z.name).
    const std::string counted_sql = "SELECT count(z.name) FROM f " + join_kw + " z ON f.k = z.id";
    const std::string counted_ref =
        "SELECT count(CASE WHEN z.name IS NULL THEN NULL ELSE z.name || '' END) FROM f " + join_kw + " z ON f.k = z.id";
    CHECK(CollectScalarInt(session.Sql(counted_sql).Collect()) ==
          CollectScalarInt(session.Sql(counted_ref).Collect()));
  };

  check_join("JOIN");
  check_join("LEFT JOIN");
  check_join("RIGHT JOIN");
  check_join("FULL JOIN");

  // Single-row CROSS JOIN (both non-null and NULL single build row).
  session.Execute("CREATE TABLE one_val AS SELECT 'only_one' AS name");
  session.Execute("CREATE TABLE one_null AS SELECT CAST(NULL AS VARCHAR) AS name");
  const auto cross_val = CollectTextSums(
      session.Sql("SELECT o.name, sum(f.v) FROM f CROSS JOIN one_val o GROUP BY 1").Collect());
  CHECK(cross_val.size() == 1u);
  CHECK(cross_val.at(std::string("only_one")) == CollectScalarInt(session.Sql("SELECT sum(v) FROM f").Collect()));
  CHECK(CollectScalarInt(session.Sql("SELECT count(o.name) FROM f CROSS JOIN one_val o").Collect()) == 8000);

  const auto cross_null = CollectTextSums(
      session.Sql("SELECT o.name, sum(f.v) FROM f CROSS JOIN one_null o GROUP BY 1").Collect());
  CHECK(cross_null.size() == 1u);
  CHECK(cross_null.at(std::nullopt) == CollectScalarInt(session.Sql("SELECT sum(v) FROM f").Collect()));
  CHECK(CollectScalarInt(session.Sql("SELECT count(o.name) FROM f CROSS JOIN one_null o").Collect()) == 0);
}

void MultiBatchBuildAndNonAggregateConsumers() {
  RuntimeOptions opts;
  opts.cpu_threads = 4;
  auto runtime = Runtime::Make(opts);
  Session session(runtime);

  // Multi-batch build table via Table::FromBatches (distinct texts in batch 0 vs batch 1)
  // so FinishBuild must concatenate both batches into one shared build dictionary.
  const auto part0 = session.Sql(
      "SELECT range::INTEGER AS id, "
      "  CASE WHEN range % 13 = 0 THEN NULL ELSE 'dept_' || (range % 11) END AS name "
      "FROM range(1000)").Collect();
  const auto part1 = session.Sql(
      "SELECT (range + 1000)::INTEGER AS id, "
      "  CASE WHEN (range + 1000) % 13 = 0 THEN NULL ELSE 'team_' || ((range + 1000) % 11) END AS name "
      "FROM range(1000)").Collect();
  std::vector<Batch> build_batches;
  build_batches.insert(build_batches.end(), part0.batches().begin(), part0.batches().end());
  build_batches.insert(build_batches.end(), part1.batches().begin(), part1.batches().end());
  const auto b2k_table = Table::FromBatches(part0.schema(), std::move(build_batches));
  CHECK(b2k_table.batches().size() >= 2u);
  session.RegisterQuery("b2k", session.FromTable(b2k_table));
  session.Execute(
      "CREATE TABLE p50k AS "
      "SELECT (range * 7919 % 2500)::INTEGER AS k, (range % 7)::BIGINT AS v "
      "FROM range(50000)");

  const auto got = CollectTextSums(
      session.Sql("SELECT b.name, sum(p.v) FROM p50k p LEFT JOIN b2k b ON p.k = b.id GROUP BY 1").Collect());
  const auto want = CollectTextSums(
      session.Sql("SELECT CASE WHEN b.name IS NULL THEN NULL ELSE b.name || '' END, sum(p.v) "
                  "FROM p50k p LEFT JOIN b2k b ON p.k = b.id GROUP BY 1").Collect());
  CHECK(got == want);

  // Three-table join: the outer join's left input is another join (KnownRows == 0 -> unknown),
  // so it must still build coded dictionaries and match the plain-text reference.
  session.Execute(
      "CREATE TABLE a_mid AS "
      "SELECT range::INTEGER AS id, (range % 2000)::INTEGER AS bid, "
      "  CASE WHEN range % 9 = 0 THEN NULL ELSE 'mid_' || (range % 7) END AS label "
      "FROM range(2500)");
  const auto three_b_got = CollectTextSums(
      session.Sql("SELECT b.name, sum(p.v) FROM p50k p "
                  "JOIN a_mid a ON p.k = a.id LEFT JOIN b2k b ON a.bid = b.id GROUP BY 1").Collect());
  const auto three_b_want = CollectTextSums(
      session.Sql("SELECT CASE WHEN b.name IS NULL THEN NULL ELSE b.name || '' END, sum(p.v) FROM p50k p "
                  "JOIN a_mid a ON p.k = a.id LEFT JOIN b2k b ON a.bid = b.id GROUP BY 1").Collect());
  CHECK(three_b_got == three_b_want);

  // Non-aggregate / unsafe consumers must receive canonical plain text (never dictionary codes).
  const auto plain = session.Sql("SELECT b.name FROM p50k p JOIN b2k b ON p.k = b.id LIMIT 50").Collect();
  for (const auto& batch : plain.batches()) CHECK(!Dictionary(Columns(batch)[0]));

  const auto filtered = CollectTextSums(
      session.Sql("SELECT b.name, count(*) FROM p50k p JOIN b2k b ON p.k = b.id "
                  "WHERE b.name IS NOT NULL GROUP BY 1").Collect());
  CHECK(filtered.find(std::nullopt) == filtered.end());
  CHECK(filtered.size() == 22u);
}

// A table `f` whose texts come as numbers of dictionary entries wherever the query lets them. Two entries have the same text. After
// some rows comes another dictionary, as in the next part of a file.
struct TextScan final : ScanPlan {
  static constexpr uint64_t kStep = 500, kDictionaryRows = 10 * kStep;
  static constexpr std::array<std::string_view, 5> kTexts = {"one", "two", "a text of more than twelve bytes", "one", ""};
  const uint64_t rows;
  const Schema fields{{{"k", Type::Int64, false, {}}, {"j", Type::Int64, false, {}}, {"v", Type::Int64, false, {}},
                       {"s", Type::Utf8, true, {}}, {"u", Type::Utf8, true, {}}}, {}};
  mutable std::set<std::string> coded;  // the texts that the last query has taken like that
  explicit TextScan(uint64_t rows) : rows(rows) {}
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return rows; }
  void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection) const override { quixote::detail::ProjectCodedText(plan, projection); }
  struct State : ScanState {
    const TextScan& plan;
    const std::shared_ptr<QueryBudget> budget;
    const std::vector<size_t> filters, outputs, coded;
    const bool filtering;
    std::vector<std::shared_ptr<const NestedColumns>> dictionaries;
    std::atomic<uint64_t> next = 0;
    struct Reader { std::vector<Column> made; uint64_t begin = 0; };
    std::vector<Reader> readers;
    State(const TextScan& plan, const std::shared_ptr<QueryBudget>& budget, const ScanProjection& projection, size_t contexts)
        : plan(plan), budget(budget), filters(projection.filters), outputs(projection.outputs), coded(projection.coded_text),
          filtering(projection.filtering), readers(contexts) {
      for (uint64_t row = 0; row < plan.rows; row += kDictionaryRows)
        dictionaries.push_back(NestedColumns::MakeDictionary(budget, Type::Utf8, kTexts.size(), MakeStrings(budget, kTexts.size(), 4, [&](size_t i) {
          return StringValue(kTexts[(i + dictionaries.size()) % kTexts.size()]);
        })));
    }
    Column Make(size_t column, uint64_t begin, uint64_t count) const {
      if (column < 3) {
        auto values = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
        for (uint64_t i = 0; i < count; ++i)
          reinterpret_cast<int64_t*>(values.data())[i] = static_cast<int64_t>(column == 0 ? (begin + i) * 37 % 110 : column == 1 ? (begin + i) % 23 : begin + i);
        return Column(std::move(values).Freeze(), {});
      }
      const auto is_null = [&](uint64_t i) { return (begin + i) % (column + 4) == 1; };
      const auto text = [&](uint64_t i) { return (begin + i) / column % kTexts.size(); };
      if (std::ranges::find(coded, column) == coded.end())
        return MakeStrings(budget, count, 4, [&](size_t i) { return is_null(i) ? StringValue() : StringValue(kTexts[text(i)]); });
      const auto place = begin / kDictionaryRows;  // where its texts are in this dictionary: that many places earlier
      auto codes = MutableBuffer::Allocate(budget, count * sizeof(uint32_t)), valid = MutableBuffer::Allocate(budget, (count + 7) / 8);
      std::memset(valid.data(), 0, (count + 7) / 8);
      for (uint64_t i = 0; i < count; ++i) {
        reinterpret_cast<uint32_t*>(codes.data())[i] = static_cast<uint32_t>((text(i) + kTexts.size() - place % kTexts.size()) % kTexts.size());
        if (!is_null(i)) valid.data()[i / 8] |= std::byte(1 << (i % 8));
      }
      Column result(std::move(codes).Freeze(), std::move(valid).Freeze());
      result.children = dictionaries[place];
      return result;
    }
    std::span<const Column> Fill(Reader& reader, const std::vector<size_t>& columns, uint64_t count) const {
      reader.made.clear();
      for (const auto column : columns) reader.made.push_back(Make(column, reader.begin, count));
      return reader.made;
    }
    ScanResult Next(QueryState&, size_t context, uint64_t max_rows, ScanWork&) override {
      const auto step = std::min(kStep, max_rows);
      auto& reader = readers[context];
      reader.begin = next.fetch_add(step);
      if (reader.begin >= plan.rows) return {ScanStatus::Finished, {}, 0, 0};
      const auto count = std::min(step, plan.rows - reader.begin);
      return {ScanStatus::Ready, Fill(reader, filtering ? filters : outputs, count), count, reader.begin};
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t context, uint32_t rows, std::span<const uint32_t>) override { return {Fill(readers[context], outputs, rows), false}; }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    coded.clear();
    for (const auto column : projection.coded_text) coded.insert(fields.fields[column].name);
    return std::make_unique<State>(*this, budget, projection, contexts);
  }
};

std::vector<std::string> SortedRows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
  std::ranges::sort(rows);
  return rows;
}

// A join hands on the texts of its left side as they come if the grouping behind it can read codes, and if it does not read them
// itself. That goes through several joins.
void TextsThroughJoins() {
  auto runtime = MakeTestRuntime({.cpu_threads = 3});
  Session session(runtime);
  const auto scan = std::make_shared<TextScan>(1100);
  session.RegisterQuery("f", QueryAccess::Make(session, std::make_shared<Input>(scan)));
  session.Execute("CREATE TABLE a AS SELECT i AS aid, CASE WHEN i % 10 <> 4 THEN 'name ' || i % 8 END AS name, CASE WHEN i % 3 > 0 THEN 'one' END AS other "
                  "FROM range(100) AS t(i)");
  session.Execute("CREATE TABLE b AS SELECT i AS bid, CASE WHEN i % 7 <> 2 THEN 'label ' || i % 3 END AS label FROM range(4, 30) AS t(i)");
  using Names = std::set<std::string>;
  // Groups the result of a join by some columns, and says which texts of `f` come as codes for that. The rows have to be those of
  // the same grouping of a table that has the result of the join, and so no codes.
  const auto check = [&](const std::string& from, const std::vector<std::pair<std::string, Names>>& groupings) {
    session.RegisterTable("joined", session.Sql("SELECT * FROM " + from).Collect());
    for (const auto& [columns, coded] : groupings) {
      const auto wanted = SortedRows(session.Sql("SELECT " + columns + " FROM joined GROUP BY ALL").Collect());
      const auto rows = SortedRows(session.Sql("SELECT " + columns + " FROM " + from + " GROUP BY ALL").Collect());
      if (rows != wanted || rows.size() < 2 || scan->coded != coded) std::cerr << columns << " FROM " << from << "\n";
      CHECK(rows == wanted && rows.size() > 1 && scan->coded == coded);
    }
  };
  for (const std::string first : {"", "LEFT ", "RIGHT ", "FULL "}) {
    const auto one = "f " + first + "JOIN a ON k = aid";
    check(one, {{"s, sum(v)", {"s"}}, {"s, u, name, count(other)", {"s", "u"}}});
    for (const std::string second : {"", "LEFT ", "RIGHT ", "FULL "})
      check(one + " " + second + "JOIN b ON j = bid", {{"s, name, other, label, sum(v)", {"s"}}, {"label, count(name), count(u), count(s)", {}}});
  }
  // The second join reads a text in its condition, or the grouping needs it as it is.
  for (const std::string type : {"", "LEFT ", "FULL "}) {
    const auto two = "f LEFT JOIN a ON k = aid " + type + "JOIN b ON j = bid";
    check(two + " AND name <> label", {{"other, s, count(*)", {"s"}}, {"name, max(name), other", {}}});
    check(two + " AND (other < label OR s < 'two')", {{"other, s, count(*)", {}}});
  }
  // The same for keys, and for the step between two joins.
  check("f JOIN a ON s = other", {{"s, u, sum(v)", {"s", "u"}}});
  check("f JOIN a ON s = other AND k = aid", {{"s, u, sum(v)", {"u"}}});
  check("a JOIN b ON aid = bid JOIN f ON other = s AND bid = j", {{"name, other, label", {}}});
  check("f LEFT JOIN a ON k = aid LEFT JOIN b ON 'label ' || length(s) = label", {{"s, u, name, label", {"u"}}});
  check("(SELECT s AS x, s AS y, j FROM f LEFT JOIN a ON k = aid) AS q LEFT JOIN b ON j = bid", {{"x, max(y), label", {}}, {"x, y, label", {"s"}}});
  check("(SELECT s AS x, s AS y, k FROM f) AS q LEFT JOIN a ON k = aid AND x <> name", {{"x, y, count(*)", {}}});
  // Rows of one side only.
  check("f WHERE k IN (SELECT aid FROM a WHERE other IS NULL)", {{"s, u, sum(v)", {"s", "u"}}});
  // The scan gives `s` twice here, for the grouping and as one of two keys. Such a key can be a code, too.
  check("f WHERE NOT EXISTS (SELECT 1 FROM a WHERE aid = k AND other = s)", {{"s, u, sum(v)", {"s", "u"}}});
  check("f JOIN a ON k = aid WHERE j IN (SELECT bid FROM b)", {{"s, name, sum(v)", {"s"}}});
  // Nobody knows before the second join which rows have partners, and some have two.
  check("f JOIN a ON k = aid JOIN b ON (j + aid) % 14 = bid // 2", {{"s, name, label, sum(v)", {"s"}}});
  check("f JOIN a ON k = aid WHERE (j + aid) % 14 IN (SELECT bid FROM b)", {{"s, name, sum(v)", {"s"}}});
  check("f LEFT JOIN a ON k = aid WHERE NOT EXISTS (SELECT 1 FROM b WHERE bid = (j + aid) % 14)", {{"s, name, sum(v)", {"s"}}});
  // One row on the other side, and the last one before a time.
  check("f JOIN a ON k = aid CROSS JOIN (SELECT max(label) AS label FROM b) AS m", {{"s, name, label", {"s"}}});
  session.RegisterQuery("latest", session.Sql("SELECT * FROM f").AsofJoin(session.Sql("SELECT * FROM a"), {}, {}, "k", "aid"));
  check("latest", {{"s, name, sum(v)", {}}});
}

// A join makes batches of up to some bytes, and of up to some rows if its texts are codes.
void LongTextsTakeNoRoom() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2});
  Session session(runtime, 32 << 20);
  session.Execute("CREATE TABLE a AS SELECT i AS aid, repeat('x', 16000) || i AS name FROM range(50) AS t(i)");
  session.Execute("CREATE TABLE b AS SELECT i AS bid, 'label ' || i AS label FROM range(25) AS t(i)");
  session.Execute("CREATE TABLE f AS SELECT i * 37 % 55 AS k, i % 23 AS j FROM range(5000) AS t(i)");
  const auto most_batches = [&](const std::string& key, const std::string& from) {
    const auto groups = session.Sql("SELECT " + key + ", count(*) FROM " + from + " GROUP BY 1").Collect({.profile = true});
    CHECK(groups.num_rows() >= 50 && groups.num_rows() <= 51);
    uint64_t most = 0;
    const auto profile = groups.profile();
    for (const auto& op : profile->operators) if (op.name == "HashJoin") most = std::max(most, op.batches_out);
    return most;
  };
  // If each row stays one row, the batch of the table goes through the joins as it is.
  for (const std::string from : {"f LEFT JOIN a ON k = aid LEFT JOIN b ON j = bid", "f LEFT JOIN a ON k = aid RIGHT JOIN b ON j = bid FULL JOIN b AS c ON j = c.bid WHERE k >= 0"})
    CHECK(most_batches("name", from) == 1);
  // So do the rows that stay if a few of them find nobody. Their texts would take 76 MB.
  CHECK(most_batches("name", "f LEFT JOIN a ON k = aid JOIN (SELECT * FROM b WHERE bid <> 3) AS few ON j = bid") == 1);
  // Rows get several partners or none, which nobody knows before the join.
  const std::string some = "f JOIN a ON k = aid JOIN b ON (j + aid) % 14 = bid // 2";
  CHECK(most_batches("name", some) < 6);
  CHECK(most_batches("name", "f JOIN a ON k = aid WHERE (j + aid) % 5 IN (SELECT bid FROM b WHERE bid <> 3)") < 6);
  CHECK(most_batches("name", "f JOIN a ON k = aid CROSS JOIN (SELECT max(label) FROM b) AS m") < 6);
  CHECK(most_batches("name || ''", some) > 12);
}

// A filter can leave a few rows of each batch. The scan puts them together before it hands them on, also if their texts are codes, of
// one dictionary or of several.
void FewRowsOfEachBatch() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30});
  Session session(runtime);
  const auto scan = std::make_shared<TextScan>(60 * TextScan::kStep);
  session.RegisterQuery("f", QueryAccess::Make(session, std::make_shared<Input>(scan)));
  session.Execute("CREATE TABLE a AS SELECT i AS aid, 'name ' || i % 8 AS name FROM range(100) AS t(i)");
  const std::string from = "f LEFT JOIN a ON k = aid WHERE v % 100 BETWEEN 7 AND 9";
  session.RegisterTable("joined", session.Sql("SELECT * FROM " + from).Collect());
  for (const std::string columns : {"s, sum(v)", "s, u, name, count(*), sum(v)"}) {
    const auto groups = session.Sql("SELECT " + columns + " FROM " + from + " GROUP BY ALL").Collect({.profile = true});
    CHECK(scan->coded.contains("s"));
    CHECK(SortedRows(groups) == SortedRows(session.Sql("SELECT " + columns + " FROM joined GROUP BY ALL").Collect()));
    const auto profile = groups.profile();
    for (const auto& op : profile->operators) if (op.name == "HashJoin") CHECK(op.batches_in < 20);
  }
}

// The left rows of a join that does not fit into memory wait on disk, as texts. What comes out of it can go on through another join.
void LeftTextsOnDisk() {
  const Directory directory;
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 2, .spill_directory = directory.path});
  Session session(runtime);
  const auto scan = std::make_shared<TextScan>(6000);
  session.RegisterQuery("f", QueryAccess::Make(session, std::make_shared<Input>(scan)));
  session.Execute("CREATE TABLE w AS SELECT i AS wid, 'w' || i % 3 AS wide FROM range(1500, 7500) AS t(i)");
  session.Execute("CREATE TABLE a AS SELECT i AS aid, 'name ' || i % 8 AS name FROM range(100) AS t(i)");
  for (const std::string type : {"", "LEFT ", "FULL "}) {
    const auto query = session.Sql("SELECT s, wide, name, count(*), sum(v) FROM f " + type + "JOIN w ON v = wid LEFT JOIN a ON k = aid GROUP BY ALL");
    const auto wanted = SortedRows(query.Collect());
    const JoinsGoToDisk always;
    const auto groups = query.Collect({.profile = true});
    CHECK(scan->coded == std::set<std::string>{"s"});
    CHECK(groups.profile()->total_spilled_bytes > 0);
    CHECK(SortedRows(groups) == wanted);
  }
}

void CountedOnlySkipsLongTextCopies() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  auto runtime = Runtime::Make(opts);
  Session session(runtime);

  // 100 rows of 4 KiB texts on build side, 20,000 probe rows -> plain text output would be ~80 MiB.
  session.Execute(
      "CREATE TABLE big_b AS "
      "SELECT range::INTEGER AS id, "
      "  CASE WHEN range % 5 = 0 THEN NULL ELSE repeat('z', 4096) END AS payload "
      "FROM range(100)");
  session.Execute(
      "CREATE TABLE big_p AS "
      "SELECT (range % 120)::INTEGER AS k FROM range(20000)");

  ExecutionOptions tight;
  tight.memory_limit = 4ULL << 20;
  const int64_t got = CollectScalarInt(
      session.Sql("SELECT count(b.payload) FROM big_p p LEFT JOIN big_b b ON p.k = b.id").Collect(tight));
  // Keys 0..99 match; of those, 80 are non-NULL. 20000 / 120 = 166 full cycles (80 non-null each) + 80 remainder (0..79 -> 64 non-null).
  int64_t want = 0;
  for (int i = 0; i < 20000; ++i) {
    const int k = i % 120;
    if (k < 100 && k % 5 != 0) ++want;
  }
  CHECK(got == want);
}
}  // namespace

int main() {
  RUN(SpillWriterRejectsCodedColumn());
  RUN(SpilledJoinWritesNoCodedColumns());
  RUN(DuplicateTextsNullsAndJoinTypes());
  RUN(MultiBatchBuildAndNonAggregateConsumers());
  RUN(TextsThroughJoins());
  RUN(LongTextsTakeNoRoom());
  RUN(FewRowsOfEachBatch());
  RUN(LeftTextsOnDisk());
  RUN(CountedOnlySkipsLongTextCopies());
  return 0;
}
