// SPDX-License-Identifier: MIT
// A scan of Parquet hands on a decimal of up to 18 digits in 32 or 64 bits, and other sources in 128. The operators above it take both,
// also in one column, and the caller only gets 128.
#include <algorithm>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int kFiles = 20, kRows = 300;  // The rows of a file.

struct Directory {  // Goes last, after the runtime has closed its files.
  std::filesystem::path path = MakeTestDirectory("quixote-narrow-decimals");
  ~Directory() { std::filesystem::remove_all(path); }
};
struct Files {
  explicit Files(unsigned threads) : runtime(MakeTestRuntime({.cpu_threads = threads, .memory_limit = 256 << 20, .spill_directory = directory.path / "spill"})), session(runtime, 64 << 20) {
    EnableParquetSql(session);
    session.Execute("CREATE TABLE t AS SELECT k, CASE WHEN k % 11 > 0 THEN ((k * 7919 % 100003 - 50000) * 10000000001)::DECIMAL(18, 0) END AS d, (50 - k * 31 % 101)::DECIMAL(9, 2) AS e, "
                    "lpad(k::VARCHAR, 80, 'x') AS s FROM range(" + std::to_string(2 * kFiles * kRows) + ") AS r(k)");
    for (int file = 0; file < kFiles; ++file) WriteParquet(session.Sql("SELECT * FROM t WHERE " + Part(2 * file)), Path(file));
  }
  std::string Path(int file) const { return (directory.path / (std::to_string(file) + ".parquet")).generic_string(); }
  static std::string Part(int part) { return "k >= " + std::to_string(part * kRows) + " AND k < " + std::to_string((part + 1) * kRows); }
  // All rows of t, in turn from a file and from memory.
  std::string Mixed() const {
    std::string sql;
    for (int file = 0; file < kFiles; ++file)
      sql += (file ? " UNION ALL " : "(") + ("SELECT * FROM '" + Path(file)) + "' UNION ALL SELECT * FROM t WHERE " + Part(2 * file + 1);
    return sql + ")";
  }
  Directory directory;
  std::shared_ptr<Runtime> runtime;
  Session session;
};

std::vector<std::string> Rows(ResultStream stream, bool in_order) {
  std::vector<std::string> rows;
  while (const auto batch = stream.Next())
    for (uint64_t row = 0; row < batch->num_rows(); ++row) {
      rows.emplace_back();
      for (size_t c = 0; c < batch->schema().fields.size(); ++c) {
        const auto& column = Columns(*batch)[c];
        CHECK(!column.value_width);
        rows.back() += Show(column, batch->schema().fields[c].type, row) + " ";
      }
    }
  if (!in_order) std::ranges::sort(rows);
  return rows;
}

// A sort has the narrow values and gives them to the caller: from memory, from the best rows so far, and from disk.
void SortedAndReadAsAStream(unsigned threads) {
  Files files(threads);
  std::string paths;
  for (int file = 0; file < kFiles; ++file) paths += (file ? ", '" : "'") + files.Path(file) + "'";
  const std::string narrow = "SELECT d, e, k, s FROM read_parquet([" + paths + "]) ", wide = "SELECT d, e, k, s FROM t WHERE k // " + std::to_string(kRows) + " % 2 = 0 ";
  for (const std::string rest : {"ORDER BY d, k", "ORDER BY s DESC", "ORDER BY e DESC, k LIMIT 100", "ORDER BY k LIMIT 2500 OFFSET 7"}) {
    const auto want = Rows(files.session.Sql(wide + rest).Stream(), true);
    for (const uint64_t kib : {64 << 10, 1500}) CHECK(Rows(files.session.Sql(narrow + rest).Stream({.memory_limit = kib << 10}), true) == want);
  }
  CHECK(files.runtime->stats().total_spilled_bytes);
}

// One write of a join on disk takes rows of several batches, narrow ones and others.
void JoinedOnDisk(unsigned threads) {
  Files files(threads);
  const auto join = [](const std::string& rows) { return "SELECT a.k, a.d, a.e, b.d AS f FROM " + rows + " AS a JOIN " + rows + " AS b ON a.s = b.s"; };
  const auto want = Rows(files.session.Sql(join("t")).Stream(), false);
  CHECK(want.size() == 2 * kFiles * kRows);
  for (const uint64_t kib : {1500, 2000, 3000}) {
    const auto before = files.runtime->stats().total_spilled_bytes;
    CHECK(Rows(files.session.Sql(join(files.Mixed())).Stream({.memory_limit = kib << 10}), false) == want);
    CHECK(files.runtime->stats().total_spilled_bytes > before);
  }
}
// A join on disk reads many small pieces as one batch. It can write these rows once more, so they get no wider than the widest piece.
void JoinedPiecesStayNarrow() {
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  const Schema schema{{{"d", Type::Decimal128(18, 2), true}}};
  const auto piece = [&]<class Number>(Number, std::initializer_list<int64_t> values) {
    auto numbers = MutableBuffer::Allocate(budget, values.size() * sizeof(Number));
    std::ranges::transform(values, reinterpret_cast<Number*>(numbers.data()), [](int64_t value) { return static_cast<Number>(value); });
    // The first value is not part of it.
    return MakeSinkBatch(budget, schema, values.size() - 1, std::vector{Column{std::move(numbers).Freeze(), {}, 1, sizeof(Number) < 16 ? uint8_t(sizeof(Number)) : uint8_t{0}}});
  };
  const auto small = piece(int32_t{}, {7, -1, 2147483647}), other = piece(int32_t{}, {7, -2147483648}), medium = piece(int64_t{}, {7, -999999999999999999, 5}), wide = piece(Int128{}, {7, -3, 999999999999999999});
  const struct { std::vector<Batch> pieces; int width; std::vector<std::string> rows; } cases[]{
      {{small, other}, 4, {"-1", "2147483647", "-2147483648"}},
      {{small, medium}, 8, {"-1", "2147483647", "-999999999999999999", "5"}},
      {{medium, other, wide}, 0, {"-999999999999999999", "5", "-2147483648", "-3", "999999999999999999"}}};
  for (const auto& [pieces, width, rows] : cases) {
    const auto joined = JoinBatches(budget, pieces);
    CHECK(Columns(joined)[0].value_width == width && joined.num_rows() == rows.size());
    for (size_t row = 0; row < rows.size(); ++row) CHECK(ShowRow(joined, row) == rows[row]);
  }
}
}  // namespace

int main() {
  RUN(JoinedPiecesStayNarrow());
  for (const unsigned threads : {1, 4}) {
    RUN(SortedAndReadAsAStream(threads));
    RUN(JoinedOnDisk(threads));
  }
}
