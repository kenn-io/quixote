// SPDX-License-Identifier: MIT
// ScanVortex through the real pipeline: ordered output across granules and
// files, column selection, filters, repeatability, cancellation and budgets.
#include "quixote/vortex.h"
#include "vortex/deferred_payload.h"
#include "vortex/narrow_decimal.h"
#include "vortex/scan_plan.h"
#include "vortex/file_sink.h"
#include "expression.h"
#include "query.h"
#include "pipeline.h"
#include "runtime.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
#include <algorithm>
#include <iostream>
#include <numeric>
#include <thread>

namespace {
using namespace quixote;
using namespace vortex_test;
namespace vx = quixote::detail::vortex;

void Write(const Query& query, const std::string& path) {
  const auto shared = vx::SharedSession({});
  const auto& session = *shared;
  vx::FileSink sink(session, path, query.schema());
  const auto table = query.Collect();
  for (const auto& batch : table.batches()) sink.Push(batch);
  sink.Close();
}

// A scan with an explicit granule size, built like ScanVortex.
Query Scan(const Session& session, std::vector<std::string> paths, uint64_t granule_rows,
           std::optional<std::vector<std::string>> columns = std::nullopt,
           vx::Pushdown pushdown = vx::Pushdown::Adaptive) {
  auto plan = vx::MakeVortexScan(std::move(paths), std::move(columns), granule_rows, pushdown);
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(plan)));
}

std::vector<Cell> Range(int64_t begin, int64_t end) {
  std::vector<Cell> out;
  for (int64_t i = begin; i < end; ++i) out.push_back(i);
  return out;
}

void ForContexts(const std::function<void(ExecutionOptions)>& body) {
  for (std::size_t contexts : {std::size_t{1}, std::size_t{4}}) body({.max_contexts = contexts});
}

void OrderedEqualsSource(const Session& s, const TempDir& dir) {
  const auto path = dir.File("ordered.vortex");
  Write(Ids(s, 20000).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  ForContexts([&](ExecutionOptions options) {
    const auto table = Scan(s, {path}, 1000).Collect(options);
    CHECK(Int64s(table, 0) == Range(0, 20000));
    const auto text = Strings(table, 1);
    CHECK(text[0] == std::optional<std::string>{"0"} && text[19999] == std::optional<std::string>{"19999"});
  });
}

void ReduceAcrossFiles(const Session& s, const TempDir& dir) {
  const auto a = dir.File("reduce-a.vortex"), b = dir.File("reduce-b.vortex");
  const auto values = NullEveryTenth(Col("id"), Type::Int64).Alias("v");
  Write(Ids(s, 5, -2).Select({values}), a);
  Write(Ids(s, 6, 8).Select({values}), b);
  // The second file starts in the middle of a four-granule claim.
  const auto query = Scan(s, {a, b}, 1).Select({Col("v").Min().Alias("lo"),
      Col("v").Max().Alias("hi"), Col("v").Sum().Alias("total"), Col("v").Count().Alias("n")});
  ForContexts([&](ExecutionOptions options) {
    const auto table = query.Collect(options);
    CHECK(Int64s(table, 0) == (std::vector<Cell>{-2}));
    CHECK(Int64s(table, 1) == (std::vector<Cell>{13}));
    CHECK(Int64s(table, 2) == (std::vector<Cell>{53}));
    CHECK(Int64s(table, 3) == (std::vector<Cell>{9}));
  });
}

void ReductionSlices(Session& s, const TempDir& dir) {
  const auto path = dir.File("reduction-slices.vortex");
  const auto id = Col("id"), key = Col("key");
  Write(Ids(s, 12).Select({NullEveryTenth(id, Type::Int64).Alias("id"),
      IfElse(id.Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0})), LitUtf8("even"),
             LitUtf8("a longer odd key")).Alias("key")}), path);
  // Pull several slices from one Arrow batch. Both columns keep the original
  // origin while the slice advances, including the nullable integer bitmap.
  auto plan = vx::MakeVortexScan({path}, std::nullopt, 12);
  auto query = detail::RuntimeAccess::Start(s, [&](detail::QueryState& state, size_t index) {
    auto input = detail::BindInput(plan->schema());
    auto bound = detail::BindGroupBy(input, {key}, {id.CountDistinct(), CountRows()});
    auto scan = plan->Open(state.budget(), detail::PruneInput(bound), 1, {});
    detail::ScanWork work;
    for (uint64_t begin : {0, 5, 10}) {
      const auto next = scan->Next(state, index, 5, work);
      CHECK(next.status == detail::ScanStatus::Ready && next.ordinal == begin);
      CHECK(next.columns.size() == 2 && next.rows == (begin == 10 ? 2 : 5));
      CHECK(next.columns[0].offset == begin && next.columns[1].offset == begin);
      CHECK(IsValid(next.columns[0], next.columns[0].offset) == (begin == 5));
      CHECK(detail::StringAt(next.columns[1], 0) == (begin == 5 ? "a longer odd key" : "even"));
    }
    CHECK(scan->Next(state, index, 5, work).status == detail::ScanStatus::Finished);
    return detail::InvokeResult::Finished;
  }, 64 << 10);
  query->Wait();

  // The grouping and distinct tables must own their entries across pulls.
  const auto scan = Scan(s, {path, path}, 3);
  ForContexts([&](ExecutionOptions options) {
    const auto counts = scan.GroupBy({}, {id.CountDistinct().Alias("ids"), key.CountDistinct().Alias("keys")})
                            .Collect(options);
    CHECK(Int64s(counts, 0) == (std::vector<Cell>{10}));
    CHECK(Int64s(counts, 1) == (std::vector<Cell>{2}));
    const auto groups = scan.GroupBy({key}, {id.CountDistinct().Alias("ids"), CountRows().Alias("n")})
                            .Sort({{"key"}}).Collect(options);
    CHECK(Strings(groups, 0) == (std::vector<std::optional<std::string>>{"a longer odd key", "even"}));
    CHECK(Int64s(groups, 1) == (std::vector<Cell>{6, 4}));
    CHECK(Int64s(groups, 2) == (std::vector<Cell>{12, 12}));
  });
}

void GranuleBoundaries(const Session& s, const TempDir& dir) {
  const auto path = dir.File("granules.vortex");
  Write(Ids(s, 10001), path);
  for (uint64_t granule : {uint64_t{1}, uint64_t{7}, uint64_t{4096}, uint64_t{1000000}}) {
    if (granule == 1) {  // One row per granule; keep the file small.
      const auto small = dir.File("granules-small.vortex");
      Write(Ids(s, 37), small);
      ForContexts([&](ExecutionOptions options) {
        CHECK(Int64s(Scan(s, {small}, granule).Collect(options), 0) == Range(0, 37));
      });
      continue;
    }
    ForContexts([&](ExecutionOptions options) {
      CHECK(Int64s(Scan(s, {path}, granule).Collect(options), 0) == Range(0, 10001));
    });
  }
}

void GroupedSums(const Session& s, const TempDir& dir) {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Decimal128(12, 2), true, {}}}, {}};
  auto write = [&](std::string name, std::vector<Cell> keys, std::vector<Cell> amounts) {
    const auto path = dir.File(name + ".vortex");
    Write(s.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, amounts})})), path);
    return path;
  };
  const auto a = write("head", {-2, -1, 0, 1, 1, 2, 3, 4}, {100, 200, 301, 100, 201, 300, 100, 50});
  const auto b = write("tail", {4, 4, 4, 4, 4, 5, 6, 7}, {50, 50, 50, 50, 51, 400, 0, 300});
  const auto empty = write("empty_sum", {}, {});
  const auto missing = write("missing", {4, 4, 5, 6}, {{}, 251, {}, 301});
  const auto overlap = write("overlap", {-1, 0, 2, 3}, {101, -1, 1, 200});
  const auto hidden = write("hidden", {4, 5, -1, 6}, {0, 0, 101, 0});
  const auto interleaved = write("interleaved", {1, 2, 3, 4, 2, 3, 4, 5}, {0, 200, 302, 10, 101, -2, 290, 300});
  const auto nulls = write("nulls", {{}, -1, 0, {}, 1, 2, {}, 3}, {100, {}, {}, 100, -1, {}, 101, 201});
  auto check = [&](std::vector<std::string> paths, std::vector<Cell> keys, std::vector<Cell> sums) {
    auto query = Scan(s, paths, 4, std::vector<std::string>{"v", "k"})
        .GroupBy({Col("k")}, {Col("v").Sum().Alias("total")})
        .Filter(Col("total").Greater(LitDecimal("3.00"))).Sort({{"k"}});
    ForContexts([&](ExecutionOptions options) {
      const auto result = query.Collect(options);
      CHECK(Int64s(result, 0) == keys);
      CHECK(Values(result, 1) == sums);
    });
  };
  // A tie spans a file boundary and three granules. Only its complete sum passes.
  check({a, empty, b}, {0, 1, 4, 5}, {301, 301, 301, 400});
  check({a, missing}, {0, 1, 4, 6}, {301, 301, 301, 301});
  // A later file can rescue a rejected interior or cancel a passing one.
  check({a, overlap}, {-1, 1, 2}, {301, 301, 301});
  check({interleaved}, {2}, {301});
  // Even ordered endpoints can hide an earlier key inside a granule.
  check({a, hidden}, {-1, 0, 1}, {301, 301, 301});
  check({a, nulls}, {0, 3, {}}, {301, 301, 301});

  // The budget fits one range and the retained endpoints, but not all
  // 4096 groups. Only the last group survives HAVING.
  const auto path = dir.File("ordered_sum.vortex");
  Write(Ids(s, 4096).Select({Col("id").Cast(Type::Int32).Alias("k"),
                             Col("id").Cast(Type::Decimal128(9, 2)).Alias("v")}), path);
  auto query = Scan(s, {path}, 128).GroupBy({Col("k")}, {Col("v").Sum().Alias("total")})
      .Filter(Col("total").Greater(LitDecimal("4094.00")));
  const auto result = query.Collect({.memory_limit = 64 << 10, .max_contexts = 1});
  CHECK(Values(result, 1) == (std::vector<Cell>{409500}));
}

void BatchesLargerThanMaxRows(const Session& s, const TempDir& dir) {
  // The pipeline asks for at most 32768 rows per call; one granule holds more.
  const auto path = dir.File("large-batches.vortex");
  Write(Ids(s, 100000), path);
  ForContexts([&](ExecutionOptions options) {
    CHECK(Int64s(Scan(s, {path}, 100000).Collect(options), 0) == Range(0, 100000));
  });
}

void EmptyFilesInList(const Session& s, const TempDir& dir) {
  std::vector<std::string> paths;
  int64_t next = 0;
  for (int64_t rows : {0, 5, 0, 3, 0}) {
    paths.push_back(dir.File("part" + std::to_string(paths.size()) + ".vortex"));
    Write(Ids(s, rows, next), paths.back());
    next += rows;
  }
  ForContexts([&](ExecutionOptions options) {
    CHECK(Int64s(ScanVortex(s, paths).Collect(options), 0) == Range(0, 8));
    auto stream = Scan(s, paths, 2).Stream(options);
    std::vector<Cell> streamed;
    while (auto batch = stream.Next()) {
      auto part = Int64s(Table::FromBatches(batch->schema(), {*batch}), 0);
      streamed.insert(streamed.end(), part.begin(), part.end());
    }
    CHECK(streamed == Range(0, 8));
  });
}

void MultiFileTypeMismatch(const Session& s, const TempDir& dir) {
  const auto a = dir.File("mismatch-a.vortex"), b = dir.File("mismatch-b.vortex");
  Write(Ids(s, 3).Select({Col("id").Alias("x")}), a);
  Write(Ids(s, 3).Select({Col("id").Cast(Type::Float64).Alias("x")}), b);
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{a, b}); }, ErrorCode::Invalid,
               "incompatible Vortex type for column x in '" + b + "'");
}

void AllColumnsRequireTheSameColumnSet(const Session& s, const TempDir& dir) {
  const auto a = dir.File("set-a.vortex"), ab = dir.File("set-ab.vortex");
  Write(Ids(s, 2).Select({Col("id").Alias("a")}), a);
  Write(Ids(s, 2).Select({Col("id").Alias("a"), Col("id").Alias("b")}), ab);
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{a, ab}); }, ErrorCode::Invalid,
               "unexpected Vortex column: b");
  const auto selected = ScanVortex(s, std::vector<std::string>{a, ab}, std::vector<std::string>{"a"});
  CHECK(Int64s(selected.Collect(), 0) == (std::vector<Cell>{0, 1, 0, 1}));
}

void MissingColumnAndFile(const Session& s, const TempDir& dir) {
  const auto path = dir.File("columns.vortex");
  Write(Ids(s, 3), path);
  ExpectThrows([&] { (void)ScanVortex(s, path, std::vector<std::string>{"nope"}); }, ErrorCode::Invalid,
               "unknown Vortex column: nope");
  ExpectThrows([&] { (void)ScanVortex(s, path, std::vector<std::string>{"id", "id"}); }, ErrorCode::Invalid,
               "duplicate Vortex column: id");
  ExpectThrows([&] { (void)ScanVortex(s, dir.File("absent.vortex")); }, ErrorCode::IO, "absent.vortex");
  ExpectThrows([&] { (void)ScanVortex(s, std::vector<std::string>{}); }, ErrorCode::Invalid,
               "ScanVortex requires at least one path");
}

void PathsAreLiteral(const Session& s, const TempDir& dir) {
  std::filesystem::create_directories(dir.path() / "sub");
  const auto path = dir.File("literal.vortex");
  Write(Ids(s, 3), path);
  // Vortex treats paths as glob patterns; Quixote passes a normalized path.
  const auto dotted = (dir.path() / "sub" / ".." / "literal.vortex").string();
  CHECK(Int64s(ScanVortex(s, dotted).Collect(), 0) == Range(0, 3));

  // Quixote itself finds the files of a pattern or a folder, in sorted order, as ScanParquet does.
  std::filesystem::create_directories(dir.path() / "parts" / "more.vortex");
  Write(Ids(s, 2, 20), dir.File("parts/b.vortex"));
  Write(Ids(s, 2, 10), dir.File("parts/a.vortex"));
  Write(Ids(s, 1, 90), dir.File("parts/more.vortex/z.vortex"));
  const std::vector<Cell> both{10, 11, 20, 21};
  CHECK(Int64s(ScanVortex(s, dir.File("lit*.vortex")).Collect(), 0) == Range(0, 3));
  CHECK(Int64s(ScanVortex(s, dir.File("parts")).Collect(), 0) == both);
  CHECK(Int64s(ScanVortex(s, dir.File("parts/[ab].vortex")).Collect(), 0) == both);
  CHECK(Int64s(ScanVortex(s, dir.File("parts/**/z.vortex")).Collect(), 0) == (std::vector<Cell>{90}));
  CHECK(Int64s(ScanVortex(s, std::vector<std::string>{path, dir.File("parts/b*"), dir.File("parts")}).Collect(), 0) ==
        (std::vector<Cell>{0, 1, 2, 20, 21, 10, 11, 20, 21}));
  ExpectThrows([&] { (void)ScanVortex(s, dir.File("none*.vortex")); }, ErrorCode::IO, "no files matched");
  ExpectThrows([&] { (void)ScanVortex(s, dir.File("sub")); }, ErrorCode::IO, "contains no .vortex files");

  // ".." after a symlink resolves from the link's target, as the OS does.
  std::filesystem::create_directories(dir.path() / "target" / "inner");
  Write(Ids(s, 1, 100), dir.File("target/data.vortex"));
  Write(Ids(s, 1, 200), dir.File("data.vortex"));
  std::filesystem::create_directory_symlink(dir.path() / "target" / "inner", dir.path() / "shortcut");
  CHECK(Int64s(ScanVortex(s, dir.File("shortcut/../data.vortex")).Collect(), 0) == (std::vector<Cell>{100}));

  // A relative path inside a directory whose name is a glob must not match a sibling.
  std::filesystem::create_directories(dir.path() / "group[12]");
  std::filesystem::create_directories(dir.path() / "group1");
  Write(Ids(s, 1, 300), dir.File("group[12]/some.vortex"));
  Write(Ids(s, 1, 400), dir.File("group1/some.vortex"));
  const auto previous = std::filesystem::current_path();
  std::filesystem::current_path(dir.path() / "group[12]");
  struct Restore { std::filesystem::path path; ~Restore() { std::filesystem::current_path(path); } } restore{previous};
  ExpectThrows([&] { (void)ScanVortex(s, "some.vortex"); }, ErrorCode::NotImplemented, "glob characters");
}

void CountRowsWithoutColumns(const Session& s, const TempDir& dir) {
  const auto path = dir.File("count.vortex");
  Write(Ids(s, 12345), path);
  const auto query = ScanVortex(s, path, std::vector<std::string>{});
  CHECK(query.schema().fields.empty());
  ForContexts([&](ExecutionOptions options) {
    const auto table = query.Select({quixote::CountRows().Alias("n")}).Collect(options);
    CHECK(Int64s(table, 0) == (std::vector<Cell>{12345}));
  });
}

void DecimalSlices() {
  const Field amount{"amount", Type::Decimal128(18, 2), true, {}};
  const std::vector<Cell> values{-999999999999999999, 2, -3, 0, 5, 6, 70000000000, -8, 9, 10, -11};
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 4096);
  enum Validity { Absent, AllValid, SomeNulls };
  for (const auto validity : {Absent, AllValid, SomeNulls}) {
    auto expected = values;
    if (validity == SomeNulls) expected[1] = expected[8] = std::nullopt;
    for (size_t offset : {0, 1, 7}) {
      auto batch = FixtureBatch({{amount}, {}}, {expected}, offset, true);
      auto input = detail::Columns(batch)[0];
      if (validity == Absent) input.validity = {};
      const uint32_t identity[]{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10};
      for (size_t n = 1; n <= values.size(); ++n) {
        const auto dense = vx::NarrowDecimal(budget, amount, input, n);
        const auto scalar = vx::NarrowDecimal(budget, amount, input, n, std::span(identity).first(n));
        for (const auto* result : {&dense, &scalar}) {
          CHECK(result->value_width == 8);
          if (validity != SomeNulls || n == 1) CHECK(!result->validity.size());
          for (size_t i = 0; i < n; ++i) {
            int64_t value;
            std::memcpy(&value, result->values.data() + i * 8, 8);
            CHECK(IsValid(*result, i) == expected[i].has_value());
            CHECK(value == expected[i].value_or(0));
          }
        }
      }
      const uint32_t present[]{0, 2, 9};
      CHECK(!vx::NarrowDecimal(budget, amount, input, std::size(present), present).validity.size());
      // A gap between two complete vectors, then a tail. Move the gap
      // through each lane so a gather must not read the skipped value.
      for (size_t skip = 0; skip < values.size(); ++skip) {
        std::vector<uint32_t> rows(std::begin(identity), std::end(identity));
        rows.erase(rows.begin() + skip);
        const auto result = vx::NarrowDecimal(budget, amount, input, rows.size(), rows);
        for (size_t i = 0; i < rows.size(); ++i) {
          int64_t value;
          std::memcpy(&value, result.values.data() + i * 8, 8);
          CHECK(IsValid(result, i) == expected[rows[i]].has_value());
          CHECK(value == expected[rows[i]].value_or(0));
        }
      }
      const uint32_t selected[]{0, 1, 4, 6, 8, 10};
      const auto sparse = vx::NarrowDecimal(budget, amount, input, std::size(selected), selected);
      for (size_t i = 0; i < std::size(selected); ++i) {
        int64_t value;
        std::memcpy(&value, sparse.values.data() + i * 8, 8);
        CHECK(IsValid(sparse, i) == expected[selected[i]].has_value());
        CHECK(value == expected[selected[i]].value_or(0));
      }
    }
  }
}

// The low 64 bits of a value that needs more are another number, wherever in the slice it stands.
void DecimalsBeyond64Bits() {
  const Field amount{"amount", Type::Decimal128(12, 2), true, {}};
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 4096);
  using detail::Int128;
  constexpr size_t rows = 11;
  const Int128 beyond = Int128{1} << 64;
  uint32_t identity[rows];
  std::iota(identity, identity + rows, 0);
  for (const Int128 value : {beyond, beyond + 5, -beyond, -beyond - 5, Int128{INT64_MAX} + 1, Int128{INT64_MIN} - 1,
                             Int128{INT64_MAX}, Int128{INT64_MIN}, Int128{-1}}) {
    const bool fits = value >= INT64_MIN && value <= INT64_MAX;
    for (size_t place = 0; place < rows; ++place) {
      std::array<Int128, rows> values{7, -7, 0, 1, -1, 2, -2, 3, -3, 4, -4};
      values[place] = value;
      const auto bytes = detail::Buffer::Copy(budget, std::as_bytes(std::span(values)));
      uint8_t valid[2]{0xff, 0xff};
      const auto validity = detail::Buffer::Copy(budget, std::as_bytes(std::span(valid)));
      valid[place / 8] ^= 1 << (place % 8);
      const auto null = detail::Buffer::Copy(budget, std::as_bytes(std::span(valid)));
      const auto narrow = [&](const detail::Column& column, std::span<const uint32_t> selection) {
        const auto count = selection.empty() ? rows : selection.size();
        const auto out = vx::NarrowDecimal(budget, amount, column, count, selection);
        for (size_t i = 0; i < count; ++i) {
          int64_t got;
          std::memcpy(&got, out.values.data() + i * 8, 8);
          const auto row = selection.empty() ? i : selection[i];
          CHECK(got == (IsValid(out, i) ? values[row] : 0));
        }
      };
      for (const auto& column : {detail::Column(bytes), detail::Column(bytes, validity)}) {
        for (const auto selection : {std::span<const uint32_t>{}, std::span<const uint32_t>(identity)}) {
          if (fits) narrow(column, selection);
          else ExpectThrows([&] { narrow(column, selection); }, ErrorCode::Invalid, "\"amount\" has a value with more digits");
        }
        // It does no harm in a row that nobody takes.
        std::vector<uint32_t> others(identity, identity + rows);
        others.erase(others.begin() + place);
        narrow(column, others);
      }
      narrow(detail::Column(bytes, null), {});
    }
  }
}

void DenseGroupReaders(Session& s, const TempDir& dir) {
  const auto path = dir.File("dense_groups.vortex");
  const auto id = Col("id");
  Write(Ids(s, 128).Select({id, id.Cast(Type::Utf8).Alias("key"),
                            id.Cast(Type::Decimal128(15, 2)).Alias("amount")}), path);
  auto plan = vx::MakeVortexScan({path}, std::nullopt, 1);
  auto bound = detail::BindGroupBy(detail::BindFilter(detail::BindInput(plan->schema()),
      id.Greater(Lit(int64_t{0}))), {Col("key")}, {Col("amount").Sum()});
  auto projection = detail::PruneInput(bound);
  projection.predicates = bound.predicates;
  auto query = detail::RuntimeAccess::Start(s, [&](detail::QueryState& state, size_t) {
    // Exercise a wide scan without starting a large pool. Give each context
    // one pull before draining the rest of its ranges.
    constexpr size_t contexts = 64;
    auto scan = plan->Open(state.budget(), projection, contexts, {});
    detail::ScanWork work;
    std::vector<int64_t> ids;
    uint64_t skipped = 0;
    auto pull = [&](size_t index) {
      const auto batch = scan->Next(state, index, 1, work);
      if (batch.status == detail::ScanStatus::Finished) return false;
      if (batch.status == detail::ScanStatus::Skipped) skipped += batch.rows;
      else {
        CHECK(batch.status == detail::ScanStatus::Ready && batch.selection && batch.selection->size() == 1);
        const auto output = scan->Hydrate(index, batch.rows, *batch.selection);
        CHECK(output.compacted && output.columns.size() == 2);
        const auto& amount = output.columns[0];
        CHECK(amount.value_width == 8);
        int64_t cents;
        std::memcpy(&cents, amount.values.data(), 8);
        ids.push_back(cents / 100);
        CHECK(detail::StringAt(output.columns[1], 0) == std::to_string(ids.back()));
      }
      return true;
    };
    size_t active = 0;
    for (size_t i = 0; i < contexts; ++i) active += pull(i);
    CHECK(active > 1 && active < contexts);
    for (size_t i = 0; i < contexts; ++i)
      while (pull(i)) {}
    std::ranges::sort(ids);
    CHECK(skipped == 1 && ids.size() == 127);
    for (int64_t i = 1; i < 128; ++i) CHECK(ids[i - 1] == i);
    return detail::InvokeResult::Finished;
  }, 1 << 20);
  query->Wait();
}

void GroupedSlices(Session& s, const TempDir& dir) {
  const auto path = dir.File("grouped_slices.vortex");
  const auto id = Col("id");
  Write(Ids(s, 16).Select({NullEveryTenth(id.Cast(Type::Utf8), Type::Utf8).Alias("key"),
                           id.Cast(Type::Decimal128(15, 2)).Alias("amount")}), path);
  auto plan = vx::MakeVortexScan({path}, std::nullopt, 16);
  auto query = detail::RuntimeAccess::Start(s, [&](detail::QueryState& state, size_t index) {
    auto budget = state.budget();
    auto scan = plan->Open(budget, {.outputs = {0, 1}, .grouped_reduction = true}, 1, {});
    detail::ScanWork work;
    for (uint64_t begin : {0, 8}) {
      const auto next = scan->Next(state, index, 8, work);
      CHECK(next.status == detail::ScanStatus::Ready && next.rows == 8 && next.ordinal == begin);
      const auto& key = next.columns[0];
      CHECK(!detail::StringAt(key, begin ? 2 : 0));
      CHECK(detail::StringAt(key, 7) == (begin ? "15" : "7"));
      // The held batch already accounts for the key. Only the narrowed
      // decimal needs its own allocation for this slice.
      CHECK(!key.values.ChargedTo(*budget));
      const auto& amount = next.columns[1];
      CHECK(amount.value_width == 8 && amount.values.ChargedTo(*budget));
    }
    CHECK(scan->Next(state, index, 8, work).status == detail::ScanStatus::Finished);
    return detail::InvokeResult::Finished;
  }, 64 << 10);
  query->Wait();
}

void DenseSelection(Session& s, const TempDir& dir) {
  const auto path = dir.File("dense.vortex");
  const auto id = Col("id");
  Write(Ids(s, 16).Select({id, NullEveryTenth(id.Cast(Type::Utf8), Type::Utf8).Alias("text"),
                           id.Cast(Type::Decimal128(15, 2)).Alias("amount")}), path);
  auto plan = vx::MakeVortexScan({path}, std::nullopt, 16, vx::Pushdown::Never);
  auto query = detail::RuntimeAccess::Start(s, [&](detail::QueryState& state, size_t index) {
    auto budget = state.budget();
    auto scan = plan->Open(budget, {.filtering = true, .filters = {0}, .outputs = {1, 2, 0}}, 1, {});
    detail::ScanWork work;
    const uint32_t selected[]{0, 1, 2, 4, 5, 6, 7};
    for (uint64_t begin : {0, 8}) {
      const auto next = scan->Next(state, index, 8, work);
      CHECK(next.status == detail::ScanStatus::Ready && next.rows == 8 && next.ordinal == begin);
      const auto output = scan->Hydrate(index, 8, selected);
      CHECK(!output.compacted && output.columns.size() == 3);
      CHECK(!detail::StringAt(output.columns[0], begin ? 2 : 0));
      CHECK(detail::StringAt(output.columns[0], 7) == (begin ? "15" : "7"));
      const auto& amount = output.columns[1];
      CHECK(amount.value_width == 8 && amount.values.ChargedTo(*budget));
      int64_t last;
      std::memcpy(&last, amount.values.data() + 7 * 8, 8);
      CHECK(last == (begin ? 1500 : 700));
      CHECK(output.columns[2].values.data() == next.columns[0].values.data());
    }
    CHECK(scan->Next(state, index, 8, work).status == detail::ScanStatus::Finished);
    return detail::InvokeResult::Finished;
  }, 64 << 10);
  query->Wait();
}

void FilterAndProject(const Session& s, const TempDir& dir) {
  const auto path = dir.File("filter.vortex");
  Write(Ids(s, 2000).Select({Col("id"), Col("id").Multiply(Lit(int64_t{3})).Alias("y")}), path);
  ForContexts([&](ExecutionOptions options) {
    const auto table = Scan(s, {path}, 300, std::vector<std::string>{"y", "id"})
                           .Filter(Col("id").Less(Lit(int64_t{512})))
                           .Select({Col("y")})
                           .Collect(options);
    std::vector<Cell> expected;
    for (int64_t i = 0; i < 512; ++i) expected.push_back(3 * i);
    CHECK(Int64s(table, 0) == expected);
  });
}

// Columns of every type pushdown handles, with nulls, small decimals that
// Quixote narrows, a wide decimal, and repeated and distinct strings.
Query PushdownColumns(const Session& s, int64_t rows, int64_t first) {
  const auto id = Col("id");
  const auto cents = id.Modulo(Lit(int64_t{2000})).Subtract(Lit(int64_t{1000}));
  return Ids(s, rows, first).Select({
      id,
      NullEveryTenth(id.Multiply(Lit(int64_t{7})).Modulo(Lit(int64_t{1000})).Subtract(Lit(int64_t{500})), Type::Int64)
          .Cast(Type::Int32).Alias("i32"),
      id.Modulo(Lit(int64_t{900})).Subtract(Lit(int64_t{400})).Cast(Type::Int32).Alias("j32"),
      id.Modulo(Lit(int64_t{300})).Cast(Type::UInt16).Alias("u16"),
      id.Modulo(Lit(int64_t{200})).Subtract(Lit(int64_t{100})).Cast(Type::Int8).Alias("i8"),
      NullEveryTenth(Day(id.Modulo(Lit(int64_t{400})).Add(Lit(int64_t{9000}))), Type::Date32).Alias("day"),
      Day(id.Modulo(Lit(int64_t{300})).Add(Lit(int64_t{9100}))).Alias("day2"),
      NullEveryTenth(cents.Cast(Type::Decimal128(15, 0)).Multiply(LitDecimal("0.01")).Cast(Type::Decimal128(15, 2)),
                     Type::Decimal128(15, 2)).Alias("dec"),
      id.Subtract(Lit(int64_t{3000})).Cast(Type::Decimal128(30, 4)).Alias("wide"),
      id.Cast(Type::Decimal128(38, 1)).Alias("d38"),
      id.Cast(Type::UInt64).Alias("u64"),
      NullEveryTenth(IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{0})), LitUtf8("a"),
                            IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1})), LitUtf8("b"), LitUtf8("c"))),
                     Type::Utf8).Alias("flag"),
      id.Cast(Type::Utf8).Alias("text"),
  });
}

// Vortex returns exactly the rows Quixote's own evaluation keeps, in order,
// for every predicate form that translates; Always fails for the others.
void PushdownMatchesQuixote(const Session& s, const TempDir& dir) {
  const auto first = dir.File("push-a.vortex"), second = dir.File("push-b.vortex");
  Write(PushdownColumns(s, 6000, 0), first);
  Write(PushdownColumns(s, 3000, 6000), second);
  const auto i32 = Col("i32"), j32 = Col("j32"), day = Col("day"), dec = Col("dec"), flag = Col("flag");
  const auto date = [](int days) { return Lit(std::chrono::sys_days{std::chrono::days{days}}); };
  const std::vector<std::pair<std::string, Expr>> pushed{
      {"i32 < 100", i32.Less(Lit(int64_t{100}))},
      {"i32 = 7", i32.Equal(Lit(int64_t{7}))},
      {"i32 != 7", i32.NotEqual(Lit(int64_t{7}))},
      {"100 > i32", Lit(int64_t{100}).Greater(i32)},
      {"i32 >= 250", i32.GreaterEqual(Lit(int64_t{250}))},
      {"u16 between", detail::ExprAccess::Between(Col("u16"), Lit(int64_t{10}), Lit(int64_t{20}))},
      {"i8 < -90", Col("i8").Less(Lit(int64_t{-90}))},
      {"day range", day.GreaterEqual(date(9100)).And(day.Less(date(9200)))},
      {"day < day2", day.Less(Col("day2"))},
      {"i32 < j32", i32.Less(j32)},
      {"i32 + 1 < 5", i32.Add(Lit(int64_t{1})).Less(Lit(int64_t{5}))},  // The engine makes it i32 < 4.
      {"dec < 1.5", dec.Less(LitDecimal("1.5"))},
      {"dec <= 3", dec.LessEqual(LitDecimal("3"))},
      {"dec = -2.25", dec.Equal(LitDecimal("-2.25"))},
      {"wide >= 10", Col("wide").GreaterEqual(LitDecimal("10.5"))},
      {"d38 < 100", Col("d38").Less(LitDecimal("100"))},
      {"u64 in", Col("u64").IsIn({int64_t{3}, int64_t{4000}})},
      {"flag = b", flag.Equal(LitUtf8("b"))},
      {"flag != b", flag.NotEqual(LitUtf8("b"))},
      {"flag in", flag.IsIn({std::string("a"), std::string("c")})},
      {"i32 in", i32.IsIn({int64_t{-500}, int64_t{7}, int64_t{499}})},
      {"text = 4321", Col("text").Equal(LitUtf8("4321"))},
      {"i32 is null", i32.IsNull()},
      {"dec is not null", dec.IsNotNull()},
      {"not i32 < 0", i32.Less(Lit(int64_t{0})).Not()},
      {"or with nulls", i32.Less(Lit(int64_t{-400})).Or(flag.Equal(LitUtf8("a")))},
      {"not or with nulls", i32.Less(Lit(int64_t{-400})).Or(flag.Equal(LitUtf8("a"))).Not()},
      {"none pass", Col("id").Less(Lit(int64_t{-1}))},
  };
  for (const auto& [name, predicate] : pushed) {
    for (const std::vector<std::string>& paths : {std::vector<std::string>{first},
                                                   std::vector<std::string>{first, second}}) {
      ForContexts([&, &name = name, &predicate = predicate](ExecutionOptions options) {
        bool same = false;
        try {
          const auto never = Scan(s, paths, 700, std::nullopt, vx::Pushdown::Never).Filter(predicate);
          const auto always = Scan(s, paths, 700, std::nullopt, vx::Pushdown::Always).Filter(predicate);
          same = Int64s(always.Select({Col("id")}).Collect(options), 0) ==
                     Int64s(never.Select({Col("id")}).Collect(options), 0) &&
                 SameRows(always, never);
        } catch (const EngineError& e) {
          throw std::runtime_error(name + ": " + e.what());
        }
        if (!same) throw std::runtime_error("pushdown differs: " + name);
      });
    }
  }
  // Counting needs no output column; Vortex still returns the passing rows.
  CHECK(CountRows(Scan(s, {first}, 700, std::nullopt, vx::Pushdown::Always).Filter(i32.Less(Lit(int64_t{0})))) ==
        CountRows(Scan(s, {first}, 700, std::nullopt, vx::Pushdown::Never).Filter(i32.Less(Lit(int64_t{0})))));
  const std::vector<std::pair<std::string, Expr>> declined{
      {"float literal", i32.Cast(Type::Float64).Less(Lit(1.5))},
      {"string order", flag.Less(LitUtf8("b"))},
      {"inexact decimal", dec.Less(LitDecimal("0.555"))},
      {"computed", i32.Add(j32).Less(Lit(int64_t{5}))},
      {"literal outside the column type", Col("i8").Less(Lit(int64_t{1000}))},
      {"negative in unsigned list", Col("u64").IsIn({int64_t{-1}, int64_t{3}})},
      {"decimal past the column's precision", Col("d38").Less(LitDecimal("30000000000000000000000000000000000000"))},
      {"date past 32-bit days", day.IsIn({DateValue{int64_t{4294967296} * 86400000}})},
      {"in with null", i32.IsIn({int64_t{1}, std::monostate{}})},
      {"like", Col("text").Like("1%")},
  };
  for (const auto& [name, predicate] : declined) {
    ExpectThrows([&] { (void)Scan(s, {first}, 700, std::nullopt, vx::Pushdown::Always).Filter(predicate).Collect(); },
                 ErrorCode::NotImplemented, "Vortex cannot evaluate");
    // The default scan falls back to Quixote's evaluation.
    if (!SameRows(Scan(s, {first}, 700).Filter(predicate),
                  Scan(s, {first}, 700, std::nullopt, vx::Pushdown::Never).Filter(predicate)))
      throw std::runtime_error("fallback differs: " + name);
  }
}

void StringFilters(const Session& s, const TempDir& dir) {
  const auto path = dir.File("search.vortex");
  const auto id = Col("id"), text = Col("text");
  const auto long_value = LitUtf8(std::string(512, 'x'));
  Write(Ids(s, 4096).Select({id, id.Cast(Type::Utf8).Alias("label"),
      IfElse(id.Equal(Lit(int64_t{13})), LitUtf8("a-long-needle"),
             IfElse(id.Equal(Lit(int64_t{12})), LitUtf8("123456789012"), long_value)).Alias("text")}), path);
  // The repeated 512-byte value shares storage in the exported views. The
  // budget fits the views and the winners, but not a 2 MiB flat column.
  const auto scan = Scan(s, {path}, 4096, std::nullopt, vx::Pushdown::Never);
  const ExecutionOptions tight{.memory_limit = 512 << 10, .max_contexts = 1};
  const auto match = text.StartsWith("123").Or(text.EndsWith("needle"));
  const auto result = scan.Filter(match).Select({text, id}).Collect(tight);
  CHECK(Int64s(result, 1) == (std::vector<Cell>{12, 13}));
  CHECK(Strings(result, 0) == (std::vector<std::optional<std::string>>{"123456789012", "a-long-needle"}));
  const auto lengths = scan.Filter(text.NotEqual(LitUtf8("")))
      .Select({text.ByteLength().Sum().Alias("bytes")}).Collect(tight);
  CHECK(Int64s(lengths, 0) == (std::vector<Cell>{4094 * 512 + 12 + 13}));
  const auto selected = scan.Filter(text.Contains("long")).Select({id});
  CHECK(Int64s(selected.Collect(tight), 0) == (std::vector<Cell>{13}));
  // The first search in a deferred read also fits without expanding text.
  const auto deferred = Scan(s, {path}, 4096)
      .Filter(text.Like("%needle%").And(Col("label").Like("%3%")).And(id.Less(Lit(int64_t{4000}))))
      .Select({id, text}).Collect(tight);
  CHECK(Int64s(deferred, 0) == (std::vector<Cell>{13}));
  CHECK(Strings(deferred, 1).front() == "a-long-needle");
  CHECK(Int64s(scan.Filter(text.NotEqual(LitUtf8("")).And(text.Equal(LitUtf8("123456789012"))))
                   .Select({id}).Collect(tight), 0) == (std::vector<Cell>{12}));
  CHECK(scan.Filter(text.IsIn({std::string("a-long-needle"), std::monostate{}}).Not())
            .Select({id}).Collect(tight).num_rows() == 0);
  ExpectThrows([&] { (void)selected.Collect({.memory_limit = 32 << 10, .max_contexts = 1}); },
               ErrorCode::ResourceLimit);
}

void PartialPushdown(const Session& s, const TempDir& dir) {
  const auto a = dir.File("partial-a.vortex"), b = dir.File("partial-b.vortex");
  const auto id = Col("id"), text = Col("text"), gate = Col("gate");
  for (int first : {0, 6}) {
    Write(Ids(s, 6, first).Select({
        NullEveryTenth(id.Cast(Type::Utf8), Type::Utf8).Alias("text"),
        id, id.Modulo(Lit(int64_t{2})).Alias("gate")}), first ? b : a);
  }
  // The output, the pushed-only column and the residual have different slots.
  const auto even = gate.Equal(Lit(int64_t{0}));
  const auto mixed = text.Like("%2%").And(even.And(id.Less(Lit(int64_t{11}))));
  ForContexts([&](ExecutionOptions options) {
    options.profile = true;
    const auto scan = Scan(s, {a, b}, 2);
    const auto result = scan.Filter(mixed).Select({id}).Collect(options);
    CHECK(Int64s(result, 0) == (std::vector<Cell>{2}));
    const auto profile = result.profile();
    CHECK(profile.has_value());
    const auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
    CHECK(filter != profile->operators.end() && filter->rows_in == 12 && filter->rows_out == 1);
    uint64_t pushed = 0;
    for (const auto& span : profile->spans)
      if (span.name == "VortexScan.PushedRead") pushed += span.rows;
    CHECK(pushed == 6);
    CHECK(CountRows(scan.Filter(even).Filter(text.Like("absent%"))) == 0);
    CHECK(CountRows(scan.Filter(id.Less(Lit(int64_t{0}))).Filter(text.Like("%"))) == 0);
    const auto either = even.Or(text.Like("1%"));
    CHECK(Int64s(scan.Filter(either).Select({id}).Collect(options), 0) ==
          (std::vector<Cell>{0, 1, 2, 4, 6, 8, 10, 11}));
    CHECK(Int64s(scan.Filter(either.Not()).Select({id}).Collect(options), 0) ==
          (std::vector<Cell>{3, 5, 7, 9}));
  });
  ExpectThrows([&] {
    (void)Scan(s, {a}, 2, std::nullopt, vx::Pushdown::Always).Filter(mixed).Collect();
  }, ErrorCode::NotImplemented, "Vortex cannot evaluate");

  // A division by zero counts only in a row that all conditions keep, whatever their order. Alone it fails.
  const auto positive = id.Greater(Lit(int64_t{0}));
  const auto checked = Lit(int64_t{4}).IntDivide(id).Greater(Lit(int64_t{1}));
  const auto scan = Scan(s, {a}, 2);
  CHECK(Int64s(scan.Filter(positive.And(checked)).Select({id}).Collect(), 0) == (std::vector<Cell>{1, 2}));
  CHECK(Int64s(scan.Filter(checked).Filter(positive).Select({id}).Collect(), 0) == (std::vector<Cell>{1, 2}));
  ExpectThrows([&] { (void)scan.Filter(checked).Collect(); }, ErrorCode::Invalid, "division by zero");
  const auto computed = scan.Filter(positive).Filter(checked).Select({id}).Collect({.profile = true});
  CHECK(Int64s(computed, 0) == (std::vector<Cell>{1, 2}));
  const auto profile = computed.profile();
  CHECK(profile.has_value());
  uint64_t pushed = 0;
  for (const auto& span : profile->spans)
    if (span.name == "VortexScan.PushedRead") pushed += span.rows;
  CHECK(pushed == 5);
}

// Adaptive pushdown stops after its sample granules when most rows pass, so a
// scan mixes pushed and unpushed granules; output order and rows are unchanged.
void AdaptivePushdownMixesGranules(const Session& s, const TempDir& dir) {
  const auto path = dir.File("adaptive.vortex");
  Write(Ids(s, 20000).Select({Col("id"), Col("id").Multiply(Lit(int64_t{2})).Alias("y"),
                              Col("id").Cast(Type::Utf8).Alias("text")}),
        path);
  for (const auto& predicate : {Col("id").GreaterEqual(Lit(int64_t{5})), Col("id").Less(Lit(int64_t{1500}))}) {
    ForContexts([&](ExecutionOptions options) {
      const auto adaptive = Scan(s, {path}, 1000).Filter(predicate).Collect(options);
      const auto never = Scan(s, {path}, 1000, std::nullopt, vx::Pushdown::Never).Filter(predicate).Collect(options);
      CHECK(Int64s(adaptive, 0) == Int64s(never, 0));
      CHECK(Int64s(adaptive, 1) == Int64s(never, 1));
      CHECK(Strings(adaptive, 2) == Strings(never, 2));
    });
  }
}

void ProfileAdaptivePushdown(const Session& s, const TempDir& dir) {
  const auto path = dir.File("profile.vortex");
  Write(Ids(s, 20).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  // Vortex drops id 0 from the first 16 rows. After four pushed scans,
  // Quixote filters the remaining four rows and keeps only id 16.
  const auto result = Scan(s, {path}, 1).Filter(Col("id").Greater(Lit(int64_t{0})))
                          .Filter(Col("id").Less(Lit(int64_t{17})))
                          .Collect({.max_contexts = 1, .profile = true});
  CHECK(Int64s(result, 0) == Range(1, 17));
  const auto profile = result.profile();
  CHECK(profile.has_value());
  const auto scan = std::ranges::find(profile->operators, "VortexScan", &OperatorProfile::name);
  CHECK(scan != profile->operators.end() && scan->rows_in == 20 && scan->rows_out == 20);
  CHECK(scan->io_reads == 0 && scan->io_bytes == 0);
  const auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != profile->operators.end() && filter->rows_in == 20 && filter->rows_out == 16);
  uint64_t pushed = 0, plain = 0;
  for (const auto& span : profile->spans) {
    if (span.operator_id != scan->id) continue;
    if (span.name == "VortexScan.PushedRead") pushed += span.rows;
    if (span.name == "VortexScan.Read") plain += span.rows;
  }
  CHECK(pushed == 15 && plain == 4);

  // Four of the first sixteen pass in Vortex. The residual rejects all
  // four, but pushdown still backs off and Quixote must apply both tests.
  const auto id = Col("id");
  const auto fixed = Scan(s, {path}, 1).Filter(id.IsIn({int64_t{1}, int64_t{5}, int64_t{9},
                                                        int64_t{13}, int64_t{18}}))
                         .Filter(id.Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0})))
                         .Select({id}).Collect({.max_contexts = 1, .profile = true});
  CHECK(Int64s(fixed, 0) == (std::vector<Cell>{18}));
  const auto fixed_profile = fixed.profile();
  CHECK(fixed_profile.has_value());
  pushed = plain = 0;
  for (const auto& span : fixed_profile->spans) {
    if (span.name == "VortexScan.PushedRead") pushed += span.rows;
    if (span.name == "VortexScan.Read") plain += span.rows;
  }
  CHECK(pushed == 4 && plain == 4);
}

void DenseDecimalGroups(const Session& s, const TempDir& dir) {
  // More than four scan ranges, so the last range exercises the decision
  // after a broad sample. The same group spans both files.
  const auto a = dir.File("group-a.vortex"), b = dir.File("group-b.vortex");
  for (int64_t start : {0, 12}) {
    Write(Ids(s, 12, start).Select({Col("id"), LitUtf8("A").Alias("flag"),
                                    Col("id").Cast(Type::Decimal128(15, 2)).Alias("amount")}), start ? b : a);
  }
  const auto result = Scan(s, {a, b, a, b, a, b}, 1).Filter(Col("id").NotEqual(Lit(int64_t{3})))
      .GroupBy({Col("flag")}, {Col("amount").Sum().Alias("total")})
      .Collect({.max_contexts = 1, .profile = true});
  CHECK(Values(result, 1) == (std::vector<Cell>{81900}));
  const auto profile = result.profile();
  CHECK(profile.has_value());
  uint64_t pushed = 0;
  for (const auto& span : profile->spans)
    if (span.name == "VortexScan.PushedRead") pushed += span.rows;
  CHECK(pushed == 69);
}

void RuntimeJoinFilters(const Session& s, const TempDir& dir) {
  const auto path = dir.File("join.vortex");
  const auto id = Col("id");
  Write(Ids(s, 145).Select({id, NullEveryTenth(Day(id), Type::Date32).Alias("k"),
                            id.Cast(Type::Utf8).Alias("text")}), path);
  // Zero is a build key. A null probe must fail even if its value buffer contains zero.
  const Schema schema{{{"b", Type::Date32, false, {}}}, {}};
  const auto build = s.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{0, 1, 63, 64, 128, 129, 140}})}));
  ForContexts([&](ExecutionOptions options) {
    options.profile = true;
    const auto partial = Scan(s, {path}, 145)
                             .Filter(Col("text").Like("6%").And(id.Less(Lit(int64_t{65}))))
                             .Join(build, {"k"}, {"b"}, JoinType::LeftSemi)
                             .Select({id})
                             .Collect(options);
    CHECK(Int64s(partial, 0) == (std::vector<Cell>{63, 64}));
    const auto partial_profile = partial.profile();
    CHECK(partial_profile.has_value());
    const auto probe = std::ranges::find(partial_profile->operators, "VortexScan", &OperatorProfile::name);
    CHECK(probe != partial_profile->operators.end());
    CHECK(probe->runtime_filter_rows_in == 65 && probe->runtime_filter_rows_pruned == 62);
    // An exact text predicate removes the only variable-width column.
    // Only its three survivors need a bitmap probe.
    const auto exact = Scan(s, {path}, 145)
        .Filter(Col("text").IsIn({std::string("13"), std::string("63"), std::string("64")}))
        .Join(build, {"k"}, {"b"}, JoinType::LeftSemi).Select({id}).Collect(options);
    CHECK(Int64s(exact, 0) == (std::vector<Cell>{63, 64}));
    const auto exact_profile = exact.profile();
    CHECK(exact_profile && std::ranges::any_of(exact_profile->operators, [](const auto& op) {
      return op.name == "VortexScan" && op.runtime_filter_rows_in == 3 && op.runtime_filter_rows_pruned == 1;
    }));
    for (auto push : {vx::Pushdown::Always, vx::Pushdown::Never, vx::Pushdown::Adaptive}) {
      // Adaptive scans test the key first. The Quixote predicate still
      // has to reject id 129 after the position fetch.
      const auto result = Scan(s, {path}, push == vx::Pushdown::Adaptive ? 8 : 145, std::nullopt, push)
                              .Filter(id.Less(Lit(int64_t{129})))
                              .Select({Col("text"), Col("k")})
                              .Join(build, {"k"}, {"b"}, JoinType::LeftSemi)
                              .Select({Col("text")})
                              .Collect(options);
      CHECK(Strings(result, 0) == (std::vector<std::optional<std::string>>{"1", "63", "64", "128"}));
      const auto profile = result.profile();
      CHECK(profile.has_value());
      const auto scan = std::ranges::find(profile->operators, "VortexScan", &OperatorProfile::name);
      CHECK(scan != profile->operators.end());
      if (push == vx::Pushdown::Always) {
        CHECK(scan->runtime_filter_rows_in == 129 && scan->runtime_filter_rows_pruned == 125);
      } else {
        CHECK(scan->runtime_filter_rows_in == 145 && scan->runtime_filter_rows_pruned == 140);
      }
    }
  });
  // Keys around the number whose highest bit is set first, at id 68. Read with a sign, they would find no partner from there on.
  const std::vector<std::pair<Type, int64_t>> unsigned_keys{
      {Type::UInt8, (1LL << 7) - 68}, {Type::UInt16, (1LL << 15) - 68}, {Type::UInt32, (1LL << 31) - 68}};
  for (const auto& [type, first] : unsigned_keys) {
    const auto file = dir.File("join-" + type.ToString() + ".vortex");
    Write(Ids(s, 145).Select({id, id.Add(Lit(first)).Cast(type).Alias("k")}), file);
    const Schema wide{{{"b", Type::Int64, false, {}}}, {}};
    const auto keys = s.FromTable(Table::FromBatches(wide, {FixtureBatch(wide, {{first, first + 67, first + 68, first + 144}})}));
    ForContexts([&](ExecutionOptions options) {
      options.profile = true;
      const auto result = Scan(s, {file}, 145)
                              .Select({id, Col("k").Cast(Type::Int64).Alias("k")})  // As SQL compares two integer types.
                              .Join(keys, {"k"}, {"b"}, JoinType::LeftSemi)
                              .Select({id})
                              .Collect(options);
      CHECK(Int64s(result, 0) == (std::vector<Cell>{0, 67, 68, 144}));
      const auto profile = result.profile();
      CHECK(profile.has_value());
      const auto scan = std::ranges::find(profile->operators, "VortexScan", &OperatorProfile::name);
      CHECK(scan != profile->operators.end());
      CHECK(scan->runtime_filter_rows_in == 145 && scan->runtime_filter_rows_pruned == 141);
    });
  }
}

void DeferredJoin(const Session& s, const TempDir& dir) {
  const auto a = dir.File("no-match.vortex"), b = dir.File("probe.vortex"), blank = dir.File("blank.vortex");
  const auto id = Col("id");
  auto write = [&](const std::string& path, int64_t first, int64_t rows) {
    Write(Ids(s, rows, first).Select({id.Cast(Type::Utf8).Alias("text"),
        NullEveryTenth(id, Type::Int64).Alias("k"), id}), path);
  };
  write(a, 0, 5);
  write(blank, 0, 0);
  write(b, 5, 19);
  const Schema schema{{{"b", Type::Int64, false, {}}}, {}};
  const auto build = s.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{0, 5, 10, 16, 100}})}));
  ForContexts([&](ExecutionOptions options) {
    options.profile = true;
    const auto result = Scan(s, {a, blank, b, b}, 4)
        .Filter(Col("text").Like("5%"))
        .Join(build, {"k"}, {"b"}, JoinType::LeftSemi)
        .Select({Col("text"), Col("k")}).Collect(options);
    CHECK(Strings(result, 0) == (std::vector<std::optional<std::string>>{"5", "5"}));
    CHECK(Int64s(result, 1) == (std::vector<Cell>{5, 5}));
    const auto profile = result.profile();
    CHECK(profile.has_value());
    const auto scan = std::ranges::find(profile->operators, "VortexScan", &OperatorProfile::name);
    CHECK(scan != profile->operators.end() && scan->rows_in == 43);
    CHECK(scan->runtime_filter_rows_in == 43 && scan->runtime_filter_rows_pruned == 39);
    uint64_t payload = 0;
    for (const auto& span : profile->spans)
      if (span.name == "VortexScan.DeferredPayload") payload += span.rows;
    CHECK(payload == 4);
    const auto empty = Scan(s, {a}, 2).Join(build, {"k"}, {"b"}, JoinType::LeftSemi).Collect(options);
    CHECK(empty.num_rows() == 0);
    const auto no_match = empty.profile();
    CHECK(no_match && std::ranges::any_of(no_match->operators, [](const auto& op) {
      return op.name == "VortexScan" && op.runtime_filter_rows_in == 5 && op.runtime_filter_rows_pruned == 5;
    }));
    CHECK(std::ranges::none_of(no_match->spans, [](const auto& span) {
      return span.name == "VortexScan.DeferredPayload";
    }));
  });

  // A sparse build bitmap can match every probe key. Subsequent ranges
  // should use one read, even when a later range is sparse again.
  const auto dense = dir.File("dense.vortex");
  Write(Ids(s, 12).Select({id.Cast(Type::Utf8).Alias("text"), Lit(int64_t{5}).Alias("k"), id}), dense);
  const auto mixed = Scan(s, {dense, dense, dense, b}, 2)
      .Join(build, {"k"}, {"b"}, JoinType::LeftSemi).Select({id}).Collect({.max_contexts = 1, .profile = true});
  CHECK(mixed.num_rows() == 38 && Int64s(mixed, 0).back() == 16);
  const auto profile = mixed.profile();
  CHECK(profile.has_value());
  uint64_t payload = 0;
  for (const auto& span : profile->spans)
    if (span.name == "VortexScan.DeferredPayload") payload += span.rows;
  CHECK(payload > 0 && payload < 36);

  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session reader(runtime, 8 << 20);
  auto keys = reader.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{5, 16}})}));
  auto stream = Scan(reader, {b, b, b, b}, 2).Join(keys, {"k"}, {"b"}, JoinType::LeftSemi)
      .Select({Col("text")}).Stream({.max_contexts = 1});
  auto first = stream.Next();
  CHECK(first.has_value());
  reader.Cancel();
  stream.Close();
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
  CHECK(Strings(Table::FromBatches(first->schema(), {*first}), 0).front() == "5");
  first.reset();
  CHECK(runtime->stats().held_bytes == 0);
}

void DeferredBatchBoundaries() {
  // The two readers can return different Arrow batch sizes, even when
  // they cover exactly the same rows. Intersect runs of 2+3 with 1+3+1.
  auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 64 << 10);
  detail::BudgetResource resource(budget);
  const Field key{"k", Type::Int64, false, {}}, value{"v", Type::Int64, true, {}};
  const Schema output{{value, key}, {}};
  vx::DeferredPayload plan;
  plan.early = {1};
  plan.Split(std::vector<std::string>{"v", "k"});
  vx::DeferredRows runs(&resource);
  for (auto keys : {std::vector<Cell>{1, 1}, std::vector<Cell>{3, 4, 5}}) {
    const auto batch = FixtureBatch({{key}, {}}, {keys}, 2);
    runs.columns.push_back(detail::Columns(batch)[0]);
    runs.ends.push_back(runs.size() + batch.num_rows());
  }
  std::vector<Batch> batches;
  uint64_t delivered = 0;
  std::vector<detail::Column> slice(2);
  for (auto values : {std::vector<Cell>{10}, std::vector<Cell>{11, std::nullopt, 40}, std::vector<Cell>{50}}) {
    const auto payload = FixtureBatch({{value}, {}}, {values}, 1);
    for (uint64_t start = 0; start < payload.num_rows();) {
      const auto n = runs.Slice(plan, delivered, detail::Columns(payload), start, payload.num_rows() - start, slice);
      CHECK(n > 0);
      batches.push_back(detail::MakeBatch(budget, output, n, slice));
      delivered += n;
      start += n;
    }
  }
  const auto result = Table::FromBatches(output, std::move(batches));
  CHECK(Int64s(result, 0) == (std::vector<Cell>{10, 11, std::nullopt, 40, 50}));
  CHECK(Int64s(result, 1) == (std::vector<Cell>{1, 1, 3, 4, 5}));
}

void Repeatable(const Session& s, const TempDir& dir) {
  const auto path = dir.File("repeat.vortex");
  Write(Ids(s, 5000), path);
  const auto query = Scan(s, {path}, 700);
  CHECK(Int64s(query.Collect({.max_contexts = 4}), 0) == Range(0, 5000));
  CHECK(Int64s(query.Collect({.max_contexts = 4}), 0) == Range(0, 5000));
}

void CancelDuringPull(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  const auto path = dir.File("cancel.vortex");
  {
    Session writer(runtime, 32 << 20);
    Write(Ids(writer, 200000), path);
  }
  Session session(runtime, 32 << 20);
  auto stream = Scan(session, {path}, 4096).Stream({.max_contexts = 2});
  auto first = stream.Next();
  CHECK(first && first->num_rows() == 4096);
  session.Cancel();
  bool cancelled = false;
  try {
    while (stream.Next()) {}
  } catch (const EngineError& e) {
    cancelled = e.code() == ErrorCode::Cancelled;
  }
  CHECK(cancelled);
  stream.Close();
  // Accepted pulls drained and every scan allocation was returned.
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(Int64s(Table::FromBatches(first->schema(), {*first}), 0) == Range(0, 4096));
  first.reset();
  CHECK(runtime->stats().held_bytes == 0);
}

void SmallBudgetFailsCleanly(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session writer(runtime, 32 << 20);
  const auto path = dir.File("budget.vortex");
  Write(Ids(writer, 100000).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  Session tight(runtime, 64 << 10);
  ExpectThrows([&] { (void)Scan(tight, {path}, 100000).Collect(); }, ErrorCode::ResourceLimit);
  ExpectThrows([&] {
    (void)Scan(tight, {path}, 100000, std::nullopt, vx::Pushdown::Never)
        .Filter(Col("id").NotEqual(Lit(int64_t{3}))).Collect();
  }, ErrorCode::ResourceLimit);
  CHECK(runtime->stats().working_live_bytes == 0);
  // A filter Quixote evaluates reads Vortex's buffers without copying them;
  // they count against the budget while held, even when no row passes. Eight
  // columns of 65,536 rows hold 4 MiB; the filter needs far less than 1 MiB.
  const auto wide = dir.File("budget_wide.vortex");
  std::vector<Expr> columns{Col("id")};
  for (int i = 1; i < 8; ++i) columns.push_back(Col("id").Alias("c" + std::to_string(i)));
  Write(Ids(writer, 65536).Select(columns), wide);
  Session filtered(runtime, 1 << 20);
  ExpectThrows([&] {
    (void)Scan(filtered, {wide}, 65536, std::nullopt, vx::Pushdown::Never)
        .Filter(Col("id").Less(Lit(int64_t{-1})))
        .Collect();
  }, ErrorCode::ResourceLimit);
  // With a runtime bitmap the key and selected payload fit separately.
  // The same wide batch cannot fit if the scan reads it before probing.
  Session sparse(runtime, 2 << 20);
  auto join = [&](Session& session) {
    const Schema keys{{{"k", Type::Int64, false, {}}}, {}};
    auto build = session.FromTable(Table::FromBatches(keys, {FixtureBatch(keys, {{1, 65535}})}));
    return Scan(session, {wide}, 65536).Join(build, {"id"}, {"k"}, JoinType::LeftSemi);
  };
  ExpectThrows([&] { (void)join(tight).Collect({.max_contexts = 1}); }, ErrorCode::ResourceLimit);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(Int64s(join(sparse).Collect({.max_contexts = 1}), 7) == (std::vector<Cell>{1, 65535}));
  CHECK(runtime->stats().working_live_bytes == 0);
}

void RetainedBatchDoesNotBlock(const TempDir& dir) {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 8 << 20);
  const auto path = dir.File("retain.vortex");
  Write(Ids(session, 13).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  {
    auto stream = Scan(session, {path}, 5).Stream({.memory_limit = 64 << 10, .max_contexts = 1});
    auto first = stream.Next();
    CHECK(first && first->num_rows() == 5);
    uint64_t rows = first->num_rows();
    while (auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 13);
    stream.Close();
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().held_bytes > 0);
    const auto retained = Table::FromBatches(first->schema(), {*first});
    CHECK(Int64s(retained, 0) == Range(0, 5));
    CHECK(Strings(retained, 1) == (std::vector<std::optional<std::string>>{"0", "1", "2", "3", "4"}));
  }
  CHECK(runtime->stats().held_bytes == 0);
}

// When a filter discards every row of batch 1, State::Next must release the
// previous filter and output column views before copying batch 2 so a budget
// that fits one batch (plus temporary work) but not two still succeeds.
void FilteredEmptyBatchesReleasePreviousViews(const TempDir& dir) {
  auto setup_rt = MakeTestRuntime({2, 1, 64 << 20});
  Session setup(setup_rt, 32 << 20);
  const auto path = dir.File("empty_filter.vortex");
  // 2 granules of 65,536 rows of Int64 = ~512 KiB per granule; 2 simultaneous
  // granules (~1 MiB) + overhead would exceed a 900 KiB budget.
  Write(Ids(setup, 131072), path);
  auto tight_rt = MakeTestRuntime({1, 1, 64 << 20});
  Session tight(tight_rt, 900 << 10);
  auto result = Scan(tight, {path}, 65536).Filter(Col("id").Less(Lit(int64_t{-1}))).Collect({.max_contexts = 1});
  CHECK(result.num_rows() == 0);
  CHECK(tight_rt->stats().working_live_bytes == 0);
}

void FetchPositionsDirectAndMultiFile(const Session& session, const TempDir& dir) {
  const auto f0 = dir.File("fetch_0.vortex");
  const auto f_empty = dir.File("fetch_empty.vortex");
  const auto f2 = dir.File("fetch_2.vortex");
  Write(Ids(session, 500, 0).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f0);
  Write(Ids(session, 0, 0).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f_empty);
  Write(Ids(session, 500, 500).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f2);

  auto plan = detail::vortex::MakeVortexScan({f0, f_empty, f2}, std::nullopt, 200);
  CHECK(plan->CanFetchPositions());
  CHECK(!plan->IsPositionFetch());
  CHECK(plan->EstimatedRows() == std::optional<uint64_t>{1000});

  auto make_pos = [](std::initializer_list<uint64_t> vals) {
    auto v = std::make_shared<std::pmr::vector<uint64_t>>(vals.begin(), vals.end());
    return std::shared_ptr<const std::pmr::vector<uint64_t>>(std::move(v));
  };

  // Validation errors: null, duplicate, decreasing, out of range.
  ExpectThrows([&] { (void)plan->FetchPositions({}); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({5, 5})); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({10, 9})); }, ErrorCode::Invalid);
  ExpectThrows([&] { (void)plan->FetchPositions(make_pos({1000})); }, ErrorCode::Invalid);

  // Empty position list delivers 0 rows cleanly.
  {
    auto empty_fetch = plan->FetchPositions(make_pos({}));
    CHECK(empty_fetch && empty_fetch->IsPositionFetch() && !empty_fetch->CanFetchPositions());
    CHECK(empty_fetch->EstimatedRows() == std::optional<uint64_t>{0});
    auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(empty_fetch)).Collect();
    CHECK(tbl.num_rows() == 0);
  }

  // Span file 0, skip empty middle file, span file 2; test 1 and 4 contexts.
  {
    auto requested = make_pos({0, 1, 499, 500, 750, 999});
    auto fetch = plan->FetchPositions(requested);
    CHECK(fetch && fetch->IsPositionFetch() && !fetch->CanFetchPositions());
    CHECK(fetch->EstimatedRows() == std::optional<uint64_t>{6});
    for (std::size_t ctx : {std::size_t{1}, std::size_t{4}}) {
      auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch))
                     .Collect({.max_contexts = ctx});
      CHECK(Int64s(tbl, 0) == (std::vector<Cell>{0, 1, 499, 500, 750, 999}));
    }
  }

  // Positions hitting only file 2 (file 0 skipped completely) and count-only projection.
  {
    auto requested = make_pos({500, 600, 999});
    auto fetch = plan->FetchPositions(requested);
    auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch)).Collect();
    CHECK(Int64s(tbl, 0) == (std::vector<Cell>{500, 600, 999}));
    auto cnt = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch))
                   .Select({CountRows().Alias("n")})
                   .Collect();
    CHECK(Int64s(cnt, 0) == (std::vector<Cell>{3}));
  }

  // Contexts share long fetches. Every row arrives once and in order, also where
  // the parts of two contexts meet and where a file ends.
  const auto f3 = dir.File("fetch_3.vortex"), f4 = dir.File("fetch_4.vortex");
  Write(Ids(session, 9000, 0).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f3);
  Write(Ids(session, 3000, 9000).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("txt")}), f4);
  auto long_plan = detail::vortex::MakeVortexScan({f3, f_empty, f4}, std::nullopt, 200);
  for (const uint64_t count : {63, 64, 65, 128, 129, 255, 257, 2048, 2049, 5000}) {
    auto requested = std::make_shared<std::pmr::vector<uint64_t>>();
    std::vector<Cell> ids;
    std::vector<std::optional<std::string>> texts;
    for (uint64_t i = 0; i < count; ++i) {
      const uint64_t position = i * 12000 / count;
      requested->push_back(position);
      ids.push_back(int64_t(position));
      texts.push_back(std::to_string(position));
    }
    auto fetch = long_plan->FetchPositions(requested);
    for (std::size_t ctx : {1, 2, 3, 4}) {
      auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch)).Collect({.max_contexts = ctx});
      CHECK(Int64s(tbl, 0) == ids);
      CHECK(Strings(tbl, 1) == texts);
    }
  }

  // No context reads more than its part, unless the parts would be too small.
  auto many = std::make_shared<std::pmr::vector<uint64_t>>();
  for (uint64_t i = 0; i < 1000; ++i) many->push_back(i * 7);
  auto few = make_pos({1, 500, 8999});
  const auto largest_read = [&](const auto& positions, std::size_t contexts) {
    auto fetch = long_plan->FetchPositions(positions);
    const auto tbl = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(fetch))
                         .Collect({.max_contexts = contexts, .profile = true});
    const auto profile = tbl.profile();
    uint64_t rows = 0;
    for (const auto& span : profile->spans)
      if (span.name == "VortexScan.Read") rows = std::max(rows, span.rows);
    return rows;
  };
  CHECK(largest_read(many, 1) > 250);
  CHECK(largest_read(many, 4) <= 250);
  CHECK(largest_read(few, 4) == 3);
}

void LateMaterializedTopK(const Session& session, const TempDir& dir) {
  // 3 files totaling 12,000 rows so K = 10..50 satisfies K <= total / 64 (187).
  // Key `k` has heavy ties spanning all 3 files and periodic NULLs.
  const auto f0 = dir.File("late_0.vortex");
  const auto f1 = dir.File("late_1.vortex");
  const auto f2 = dir.File("late_2.vortex");
  auto make_part = [&](uint64_t rows, int64_t offset) {
    return Ids(session, rows, offset).Select({
        NullEveryTenth(Col("id").Modulo(Lit(int64_t{17})), Type::Int64).Alias("k"),
        NullEveryTenth(Col("id").Modulo(Lit(int64_t{5})), Type::Int64).Alias("k2"),
        Col("id"),
        Col("id").Cast(Type::Utf8).Alias("payload"),
        Col("id").Cast(Type::Decimal128(12, 2)).Alias("amt"),
    });
  };
  Write(make_part(4000, 0), f0);
  Write(make_part(4000, 4000), f1);
  Write(make_part(4000, 8000), f2);

  const std::vector<std::string> files{f0, f1, f2};
  const Table eager_table = ScanVortex(session, files).Collect();

  auto has_ops = [](const std::optional<QueryProfile>& prof, bool want_late) {
    CHECK(prof.has_value());
    bool has_fetch = false, has_gather = false;
    for (const auto& op : prof->operators) {
      if (op.name == "Fetch") has_fetch = true;
      if (op.name == "RankGather") has_gather = true;
    }
    CHECK(has_fetch == want_late);
    CHECK(has_gather == want_late);
  };

  auto check_case = [&](std::vector<SortKey> order, uint64_t limit, uint64_t offset,
                        std::optional<Expr> filter, bool expect_late) {
    auto eager_q = session.FromTable(eager_table);
    auto vx_q = ScanVortex(session, files);
    if (filter) {
      eager_q = eager_q.Filter(*filter);
      vx_q = vx_q.Filter(*filter);
    }
    const Table expected = eager_q.Sort(order).Limit(limit, offset).Collect();
    // `id` is unique, so its order is the result's row order.
    const std::size_t id_col = 2;
    CHECK(expected.schema().fields[id_col].name == "id");
    const auto expected_ids = Int64s(expected, id_col);
    for (std::size_t ctx : {std::size_t{1}, std::size_t{4}}) {
      auto collected = vx_q.Sort(order).Limit(limit, offset).Collect({.max_contexts = ctx, .profile = true});
      has_ops(collected.profile(), expect_late);
      CHECK(SameRows(session.FromTable(collected), session.FromTable(expected)));
      CHECK(Int64s(collected, id_col) == expected_ids);

      auto stream = vx_q.Sort(order).Limit(limit, offset).Stream({.max_contexts = ctx, .profile = true});
      std::vector<Batch> batches;
      while (auto b = stream.Next()) batches.push_back(std::move(*b));
      has_ops(stream.profile(), expect_late);
      auto streamed = Table::FromBatches(expected.schema(), std::move(batches));
      CHECK(SameRows(session.FromTable(streamed), session.FromTable(expected)));
      CHECK(Int64s(streamed, id_col) == expected_ids);
    }
  };

  // Single-key DESC/ASC, nulls last/first, multi-key ties across files, OFFSET, filter.
  check_case({{"k", true, false}}, 20, 0, std::nullopt, true);
  check_case({{"k", false, true}}, 25, 7, std::nullopt, true);
  check_case({{"k", true, false}, {"k2", false, true}}, 30, 5, std::nullopt, true);
  // Rank order opposite to source order within each tied `k`.
  check_case({{"k", true, false}, {"id", true}}, 40, 0, std::nullopt, true);
  check_case({{"k", true, false}}, 15, 0, Col("id").Greater(Lit(int64_t{3500})), true);
  check_case({{"k", true, false}, {"id", true}}, 15, 3, Col("payload").Like("%23%"), true);
  // Filter removing all rows: still rewrites and returns 0 rows cleanly.
  check_case({{"k", true, false}}, 10, 0, Col("id").Less(Lit(int64_t{0})), true);
  // Declined: K > total / 64 (12000 / 64 = 187).
  check_case({{"k", true, false}}, 250, 0, std::nullopt, false);
  // Declined: no saved column when all physical columns are sort keys.
  {
    auto q = ScanVortex(session, files, std::vector<std::string>{"k", "id"}).Sort({{"k", true}, {"id"}}).Limit(10);
    auto tbl = q.Collect({.profile = true});
    has_ops(tbl.profile(), false);
  }
}
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({4, 2, 512 << 20});
  Session session(runtime, 256 << 20);
  TempDir dir;
  RUN(OrderedEqualsSource(session, dir));
  RUN(ReduceAcrossFiles(session, dir));
  RUN(ReductionSlices(session, dir));
  RUN(GranuleBoundaries(session, dir));
  RUN(GroupedSums(session, dir));
  RUN(BatchesLargerThanMaxRows(session, dir));
  RUN(EmptyFilesInList(session, dir));
  RUN(MultiFileTypeMismatch(session, dir));
  RUN(AllColumnsRequireTheSameColumnSet(session, dir));
  RUN(MissingColumnAndFile(session, dir));
  RUN(PathsAreLiteral(session, dir));
  RUN(CountRowsWithoutColumns(session, dir));
  RUN(DecimalSlices());
  RUN(DecimalsBeyond64Bits());
  RUN(GroupedSlices(session, dir));
  RUN(DenseGroupReaders(session, dir));
  RUN(DenseSelection(session, dir));
  RUN(FilterAndProject(session, dir));
  RUN(PushdownMatchesQuixote(session, dir));
  RUN(StringFilters(session, dir));
  RUN(PartialPushdown(session, dir));
  RUN(AdaptivePushdownMixesGranules(session, dir));
  RUN(ProfileAdaptivePushdown(session, dir));
  RUN(DenseDecimalGroups(session, dir));
  RUN(RuntimeJoinFilters(session, dir));
  RUN(DeferredJoin(session, dir));
  RUN(DeferredBatchBoundaries());
  RUN(Repeatable(session, dir));
  RUN(CancelDuringPull(dir));
  RUN(SmallBudgetFailsCleanly(dir));
  RUN(RetainedBatchDoesNotBlock(dir));
  RUN(FilteredEmptyBatchesReleasePreviousViews(dir));
  RUN(FetchPositionsDirectAndMultiFile(session, dir));
  RUN(LateMaterializedTopK(session, dir));
  std::cout << "vortex scan tests passed\n";
}
