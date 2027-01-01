// SPDX-License-Identifier: MIT
// Join build-side coded text dictionaries and counted-only text outputs:
// duplicate build texts, NULLs in LEFT/RIGHT/FULL/CROSS joins, multi-batch builds,
// spill safety (no coded column reaches disk), and non-aggregate consumers.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <map>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "memory.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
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
  RUN(CountedOnlySkipsLongTextCopies());
  return 0;
}
