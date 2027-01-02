// SPDX-License-Identifier: MIT
// Wrapper-level reads and writes: schema mapping, exact row ranges, column
// projection and import of the Arrow representations Vortex produces.
#include "vortex/arrow_filter.h"
#include "vortex/file_sink.h"
#include "vortex/source.h"
#include "quixote/vortex.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
#include <fstream>
#include <iostream>

namespace {
using namespace quixote;
using namespace quixote::detail::vortex;
using namespace vortex_test;

void Write(const Query& query, const std::string& path) {
  const auto shared = SharedSession({});
  const auto& session = *shared;
  FileSink sink(session, path, query.schema());
  const auto table = query.Collect();
  for (const auto& batch : table.batches()) sink.Push(batch);
  sink.Close();
}

Table Read(const std::string& path, std::optional<std::vector<std::string>> columns = std::nullopt,
           std::optional<std::pair<uint64_t, uint64_t>> range = std::nullopt) {
  // Register the path so a rewritten file is not read with an old footer.
  const std::vector<std::string> paths{LiteralPath(path)};
  const auto shared = SharedSession(paths);
  const auto& session = *shared;
  auto source = FileSource::Open(session, paths[0]);
  std::vector<std::string> names;
  if (columns) names = *columns;
  else for (const auto& field : source.schema().fields) names.push_back(field.name);
  Schema schema;
  for (const auto& name : names) schema.fields.push_back(source.Select(name));
  const auto [begin, end] = range.value_or(std::pair<uint64_t, uint64_t>{0, source.rows()});
  RangeReader reader(session, source, names, begin, end);
  std::vector<Batch> batches;
  while (auto batch = reader.Next()) batches.push_back(std::move(*batch));
  return Table::FromBatches(schema, std::move(batches));
}

void RoundTripAllTypes(Session& s) {
  TempDir dir;
  const auto path = dir.File("types.vortex");
  const auto id = Col("id");
  // Rows 0..1000: row 0 and row 1000 are null in every nullable column.
  const auto source = Ids(s, 1001).Select({
      id,
      NullEveryTenth(id.Modulo(Lit(int64_t{100})).Cast(Type::Int8), Type::Int8).Alias("i8"),
      NullEveryTenth(id.Cast(Type::Int16), Type::Int16).Alias("i16"),
      NullEveryTenth(id.Cast(Type::Int32), Type::Int32).Alias("i32"),
      NullEveryTenth(id.Multiply(Lit(int64_t{1} << 40)), Type::Int64).Alias("i64"),
      NullEveryTenth(id.Modulo(Lit(int64_t{200})).Cast(Type::UInt8), Type::UInt8).Alias("u8"),
      NullEveryTenth(id.Cast(Type::UInt16), Type::UInt16).Alias("u16"),
      NullEveryTenth(id.Cast(Type::UInt32), Type::UInt32).Alias("u32"),
      NullEveryTenth(id.Cast(Type::UInt64), Type::UInt64).Alias("u64"),
      NullEveryTenth(id.Cast(Type::Float32).Divide(Lit(4.0).Cast(Type::Float32)), Type::Float32).Alias("f32"),
      NullEveryTenth(id.Cast(Type::Float64).Divide(Lit(3.0)), Type::Float64).Alias("f64"),
      NullEveryTenth(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{0})), Type::Boolean).Alias("flag"),
      NullEveryTenth(id.Cast(Type::Utf8), Type::Utf8).Alias("text"),
      NullEveryTenth(Bytes(id), Type::Binary()).Alias("bytes"),
      NullEveryTenth(Day(id), Type::Date32).Alias("day"),
      NullEveryTenth(id.Multiply(Lit(int64_t{1000000})).Cast(Type::TimestampUs()), Type::TimestampUs()).Alias("at"),
      NullEveryTenth(id.Cast(Type::Decimal128(18, 2)), Type::Decimal128(18, 2)).Alias("price"),
  });
  Write(source, path);
  const auto read = Read(path);
  CHECK(read.num_rows() == 1001);
  CHECK(read.schema().fields.size() == source.schema().fields.size());
  for (std::size_t i = 0; i < read.schema().fields.size(); ++i) {
    CHECK(read.schema().fields[i].name == source.schema().fields[i].name);
    CHECK(read.schema().fields[i].type == source.schema().fields[i].type);
  }
  CHECK(SameRows(s.FromTable(read), source));
  const auto ids = Int64s(read, 0);
  CHECK(ids.front() == Cell{0} && ids.back() == Cell{1000});
  const auto text = Strings(read, 12);
  CHECK(!text[0] && !text[1000] && text[7] == std::optional<std::string>{"7"});
}

void LargeTypesBecomeOrdinary(Session& s) {
  TempDir dir;
  const auto path = dir.File("large.vortex");
  const auto source = Ids(s, 50).Select({
      Col("id"),
      NullEveryTenth(Col("id").Cast(Type::LargeUtf8()), Type::LargeUtf8()).Alias("text"),
      NullEveryTenth(Bytes(Col("id")).Cast(Type::LargeBinary()), Type::LargeBinary()).Alias("bytes"),
  });
  Write(source, path);
  const auto read = Read(path);
  CHECK(read.schema().fields[1].type == Type::Utf8);
  CHECK(read.schema().fields[2].type == Type::Binary());
  const auto expected = source.Select({Col("id"), Col("text").Cast(Type::Utf8).Alias("text"),
                                       Col("bytes").Cast(Type::Binary()).Alias("bytes")});
  CHECK(SameRows(s.FromTable(read), expected));
}

void RangeReadsExactRows(Session& s) {
  TempDir dir;
  const auto path = dir.File("ids.vortex");
  Write(Ids(s, 10000), path);
  CHECK(Int64s(Read(path, std::nullopt, {{0, 1}}), 0) == (std::vector<Cell>{0}));
  CHECK(Int64s(Read(path, std::nullopt, {{4095, 4097}}), 0) == (std::vector<Cell>{4095, 4096}));
  CHECK(Int64s(Read(path, std::nullopt, {{9999, 10000}}), 0) == (std::vector<Cell>{9999}));
  const auto all = Int64s(Read(path), 0);
  CHECK(all.size() == 10000);
  for (int64_t i = 0; i < 10000; ++i) CHECK(all[i] == Cell{i});
}

void BatchOutlivesSourceAndReader(Session& s) {
  TempDir dir;
  const auto path = dir.File("pinned.vortex");
  Write(Ids(s, 200).Select({Col("id"), Col("id").Cast(Type::Utf8).Alias("text")}), path);
  Schema schema;
  std::vector<Batch> batches;
  {
    const std::vector<std::string> paths{LiteralPath(path)};
    const auto shared = SharedSession(paths);
    auto source = FileSource::Open(*shared, paths[0]);
    schema = source.schema();
    const std::vector<std::string> cols{"id", "text"};
    RangeReader reader(*shared, source, cols, 0, source.rows());
    while (auto batch = reader.Next()) batches.push_back(std::move(*batch));
  }
  // Delete the backing file after closing the source and reader; exported Arrow buffers must
  // still keep the read-only file mapping alive until the retained batches are dropped.
  std::filesystem::remove(path);
  const auto table = Table::FromBatches(schema, std::move(batches));
  CHECK(table.num_rows() == 200);
  const auto ids = Int64s(table, 0);
  const auto texts = Strings(table, 1);
  CHECK(ids.front() == Cell{0} && ids.back() == Cell{199});
  CHECK(texts.front() == std::optional<std::string>{"0"} && texts.back() == std::optional<std::string>{"199"});
}

void RepeatedPrunedScansAndFileReplacements(Session& s) {
  TempDir dir;
  const auto path = dir.File("replaced.vortex");
  Write(Ids(s, 500), path);
  for (int64_t i = 0; i < 32; ++i) {
    CHECK(CountRows(ScanVortex(s, path).Filter(Col("id").Equal(Lit(10000 + i)))) == 0);
  }
  for (int64_t round = 1; round <= 10; ++round) {
    Write(Ids(s, 10).Select({Col("id").Add(Lit(round * 100)).Alias("id")}), path);
    const auto got = Int64s(ScanVortex(s, path).Collect(), 0);
    CHECK(got.size() == 10 && got.front() == Cell{round * 100} && got.back() == Cell{round * 100 + 9});
  }
}

void ColumnSubsetAndZeroColumns(Session& s) {
  TempDir dir;
  const auto path = dir.File("ab.vortex");
  Write(Ids(s, 300).Select({Col("id").Alias("a"), Col("id").Multiply(Lit(int64_t{2})).Alias("b")}), path);
  const auto b = Read(path, std::vector<std::string>{"b"}, {{10, 13}});
  CHECK(b.schema().fields.size() == 1 && b.schema().fields[0].name == "b");
  CHECK(Int64s(b, 0) == (std::vector<Cell>{20, 22, 24}));
  const auto none = Read(path, std::vector<std::string>{}, {{5, 105}});
  CHECK(none.schema().fields.empty());
  CHECK(none.num_rows() == 100);
}

void ImportNormalizesDictionaryAndViews(Session& s) {
  TempDir dir;
  const auto path = dir.File("colors.vortex");
  const auto id = Col("id");
  const auto color = IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{0})), LitUtf8("red"),
      IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1})), LitUtf8("green"), LitUtf8("blue")));
  Write(Ids(s, 20000).Select({id, color.Alias("color")}), path);
  const auto read = Read(path);
  CHECK(read.schema().fields[1].type == Type::Utf8);
  const auto colors = Strings(read, 1);
  CHECK(colors.size() == 20000);
  CHECK(colors[0] == std::optional<std::string>{"red"});
  CHECK(colors[19999] == std::optional<std::string>{"green"});  // 19999 % 3 == 1
  CHECK(colors[19997] == std::optional<std::string>{"blue"});   // 19997 % 3 == 2
}

// The Vortex writer may choose plain views even for repeated values. Feed
// both dictionary layouts to the scan with sliced indices and sliced values.
void ArrowDictionaryFilters() {
  const auto release_array = [](ArrowArray* array) { array->release = nullptr; };
  const auto release_schema = [](ArrowSchema* schema) { schema->release = nullptr; };
  const uint8_t valid = 0b1101111;  // Index 4 is null and its value is garbage.
  int8_t codes[] = {0, 1, 0, 2, -1, 1, 0};
  const void* indices[] = {&valid, codes};
  const uint8_t present = 0b0111;  // Dictionary entry at physical position 3 is null.
  const char bytes[] = "skip123456789012longer-needle";
  const int32_t offsets[] = {0, 4, 16, 29, 29};
  const void* strings[] = {&present, offsets, bytes};
  uint8_t slots[4][16]{};
  const int32_t external[] = {13, 0, 1, 16};
  slots[1][0] = 12;
  std::memcpy(slots[1] + 4, bytes + 4, 12);
  std::memcpy(slots[2], external, 16);
  std::memcpy(slots[2] + 4, bytes + 16, 4);
  int64_t sizes[] = {0, 29};
  const void* views[] = {&present, slots, nullptr, bytes, sizes};
  auto ledger = std::make_shared<detail::MemoryLedger>();
  auto budget = std::make_shared<detail::QueryBudget>(ledger, 1 << 20);
  detail::BudgetResource resource(budget);
  for (bool view : {false, true}) {
    ArrowSchema type{.format = view ? "vu" : "u", .flags = ARROW_FLAG_NULLABLE, .release = release_schema};
    ArrowSchema field{.format = "c", .flags = ARROW_FLAG_NULLABLE, .dictionary = &type, .release = release_schema};
    ArrowArray values{.length = 3, .null_count = 1, .offset = 1, .n_buffers = view ? 5 : 3,
                      .buffers = view ? views : strings, .release = release_array};
    ArrowArray array{.length = 6, .null_count = 1, .offset = 1, .n_buffers = 2,
                     .buffers = indices, .dictionary = &values, .release = release_array};
    ArrowStrings column(field, array);
    auto plan = detail::BindFilter(detail::BindInput(Schema{{{"s", Type::Utf8, true, {}}}, {}}),
                                   Col("s").Like("%needle%"));
    auto predicate = *detail::StringPredicate::Bind(*plan.predicates.front());
    ArrowMatches matches(column, predicate, &resource);
    uint32_t selected[4]{};
    CHECK(matches.Refine(0, selected, true) == 1 && selected[0] == 0);
    CHECK(matches.Refine(3, std::span(selected).first(3), true) == 1 && selected[0] == 1);
    const uint32_t rows[] = {1, 2, 3, 4};
    const auto result = column.Gather(budget, 0, rows);
    CHECK(detail::StringAt(result, 0) == "123456789012");
    CHECK(!detail::StringAt(result, 1) && !detail::StringAt(result, 2));
    CHECK(detail::StringAt(result, 3) == "longer-needle");
    codes[1] = 3;
    ExpectThrows([&] { matches.Refine(0, selected, true); }, ErrorCode::Invalid, "dictionary index");
    codes[1] = 1;
    if (view) {
      // Two views can start at the same address but only the longer view
      // includes the needle. The search cache must compare both lengths.
      for (int i : {1, 2}) {
        const int32_t entry[] = {i == 1 ? 13 : 29, 0, 1, 0};
        std::memcpy(slots[i], entry, 16);
        std::memcpy(slots[i] + 4, bytes, 4);
      }
      ArrowStrings direct(type, values);
      ArrowMatches search(direct, predicate, &resource);
      auto slice = std::span(selected).first(3);
      CHECK(search.Refine(0, slice, true) == 1 && selected[0] == 1);
      sizes[1] = 28;
      ExpectThrows([&] { search.Refine(0, slice, true); }, ErrorCode::Invalid, "view reference");
    }
  }
}

void SearchViewReferences() {
  const char a[] = "not a match here", b[] = "contains-needle!";
  const int64_t sizes[]{16, 16};
  const uint8_t valid = 0b10111111;
  uint8_t slots[8][16]{};
  for (int i : {1, 2, 3, 6, 7}) {
    const int32_t entry[]{16, 0, i == 6 ? -1 : i % 2, 0};
    std::memcpy(slots[i], entry, 16);
    std::memcpy(slots[i] + 4, i % 2 ? b : a, 4);
  }
  slots[4][0] = 6;
  slots[5][0] = 5;
  for (int i : {4, 5}) std::memcpy(slots[i] + 4, "needle", 6);
  const void* buffers[]{&valid, slots, a, b, sizes};
  ArrowSchema type{.format = "vu", .release = [](ArrowSchema* s) { s->release = nullptr; }};
  ArrowArray array{.length = 7, .null_count = 1, .offset = 1, .n_buffers = 5, .buffers = buffers,
                   .release = [](ArrowArray* a) { a->release = nullptr; }};
  ArrowStrings column(type, array);
  auto plan = detail::BindFilter(detail::BindInput(Schema{{{"s", Type::Utf8, true, {}}}, {}}),
                                 Col("s").Like("%needle%"));
  auto predicate = *detail::StringPredicate::Bind(*plan.predicates.front());
  ArrowMatches search(column, predicate, std::pmr::get_default_resource());
  uint32_t rows[7]{};
  CHECK(search.Refine(0, rows, true) == 4);
  CHECK(rows[0] == 0 && rows[1] == 2 && rows[2] == 3 && rows[3] == 6);
  predicate.negate = true;
  ArrowMatches exclude(column, predicate, std::pmr::get_default_resource());
  uint32_t selected[]{0, 2, 3, 4, 5};
  CHECK(exclude.Refine(1, selected, false) == 2);
  CHECK(selected[0] == 0 && selected[1] == 3);
}

// The long s and the Kelvin sign match s and k when case is ignored. The search over views has to find them
// in a short text, which is inside the view, and in a long one, which is behind a reference.
void SearchViewsIgnoringCase() {
  const std::array<std::string, 6> texts{"TASK", "ta\u017fk", "tas\u212a", "a long text with a Task",
                                         "a long text with a ta\u017f\u212a", "a long text without it"};
  std::string bytes;
  uint8_t slots[6][16]{};
  for (size_t i = 0; i < texts.size(); ++i) {
    const auto size = static_cast<int32_t>(texts[i].size());
    std::memcpy(slots[i], &size, 4);
    if (size <= 12) {
      std::memcpy(slots[i] + 4, texts[i].data(), size);
      continue;
    }
    const int32_t place[]{0, static_cast<int32_t>(bytes.size())};
    std::memcpy(slots[i] + 4, texts[i].data(), 4);
    std::memcpy(slots[i] + 8, place, 8);
    bytes += texts[i];
  }
  const auto size = static_cast<int64_t>(bytes.size());
  const void* buffers[]{nullptr, slots, bytes.data(), &size};
  ArrowSchema type{.format = "vu", .release = [](ArrowSchema* s) { s->release = nullptr; }};
  ArrowArray array{.length = 6, .null_count = 0, .offset = 0, .n_buffers = 4, .buffers = buffers,
                   .release = [](ArrowArray* a) { a->release = nullptr; }};
  ArrowStrings column(type, array);
  const auto count = [&](const Expr& filter, bool negate) {
    auto plan = detail::BindFilter(detail::BindInput(Schema{{{"s", Type::Utf8, true, {}}}, {}}), filter);
    auto predicate = *detail::StringPredicate::Bind(*plan.predicates.front());
    predicate.negate = negate;
    ArrowMatches search(column, predicate, std::pmr::get_default_resource());
    uint32_t rows[6]{};
    return search.Refine(0, rows, true);
  };
  for (const char* pattern : {"%aSk%", "%A%k%", "ta_K", "%task"}) {
    const size_t found = pattern[0] == 't' ? 3 : 5;
    CHECK(count(Col("s").ILike(LitUtf8(pattern)), false) == found);
    CHECK(count(Col("s").ILike(LitUtf8(pattern)), true) == 6 - found);
  }
  CHECK(count(Col("s").Like("%Task%"), false) == 1 && count(Col("s").Like("%a%k%"), false) == 2);
}

void CorruptFileFailsCleanly(Session& s) {
  TempDir dir;
  const auto path = dir.File("corrupt.vortex");
  Write(Ids(s, 5000), path);
  std::filesystem::resize_file(path, std::filesystem::file_size(path) / 2);
  bool threw = false;
  try {
    (void)Read(path);
  } catch (const EngineError&) {
    threw = true;
  }
  CHECK(threw);
}
// Files written by Vortex's own Python package (tests/fixtures/vortex/README.md).
void ReadsUpstreamFixture(const std::filesystem::path& fixtures) {
  const auto read = Read((fixtures / "upstream_sample.vortex").string());
  CHECK(read.num_rows() == 1000);
  CHECK(read.schema().fields.size() == 4);
  CHECK(read.schema().fields[3].type == Type::Date32);
  const auto ids = Int64s(read, 0);
  CHECK(ids.front() == Cell{0} && ids.back() == Cell{999});
  const auto names = Strings(read, 1);
  CHECK(!names[0] && names[7] == std::optional<std::string>{"red"} && names[13] == std::optional<std::string>{"violet"});
  std::vector<double> prices;
  std::vector<int32_t> days;
  for (const auto& batch : read.batches()) {
    const auto columns = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      double price;
      int32_t day;
      std::memcpy(&price, columns[2].values.data() + (columns[2].offset + r) * 8, 8);
      std::memcpy(&day, columns[3].values.data() + (columns[3].offset + r) * 4, 4);
      prices.push_back(price);
      days.push_back(day);
    }
  }
  CHECK(prices[999] == 499.5);
  CHECK(days[0] == 18262 && days[999] == 18262 + 999);  // 2020-01-01 is day 18262.
}

void FixedSizeListsReadAsLists(const Session& s, const std::filesystem::path& fixtures) {
  const auto path = (fixtures / "upstream_fixed_size_list.vortex").string();
  const auto scan = ScanVortex(s, path);
  CHECK(scan.schema().fields[1].type.id() == TypeId::kList);
  const auto pairs = scan.Filter(Col("id").Greater(Lit(int64_t{6})))
      .Select({Col("pair").ListLength(), Col("pair").ListElement(0).Cast(Type::Int64).Alias("a"), Col("pair").ListElement(1).Cast(Type::Int64).Alias("b")})
      .Collect();
  CHECK(Int64s(pairs, 1) == (std::vector<Cell>{7, 8, 9}) && Int64s(pairs, 2) == (std::vector<Cell>{-7, -8, -9}));
}

void UnsupportedDtypeNamesColumn(const Session& s, const std::filesystem::path& fixtures) {
  const auto path = (fixtures / "upstream_unsupported.vortex").string();
  ExpectThrows([&] { (void)Read(path); }, ErrorCode::NotImplemented, "column wide");
  ExpectThrows([&] { (void)ScanVortex(s, path); }, ErrorCode::NotImplemented, "column wide");
  // Columns the engine supports stay readable when the unsupported one is not selected.
  CHECK(Int64s(ScanVortex(s, path, std::vector<std::string>{"id"}).Collect(), 0) ==
        (std::vector<Cell>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
  CHECK(CountRows(ScanVortex(s, path, std::vector<std::string>{})) == 10);
}
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  const std::filesystem::path fixtures = argv[1];
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  RUN(RoundTripAllTypes(session));
  RUN(LargeTypesBecomeOrdinary(session));
  RUN(RangeReadsExactRows(session));
  RUN(BatchOutlivesSourceAndReader(session));
  RUN(RepeatedPrunedScansAndFileReplacements(session));
  RUN(ColumnSubsetAndZeroColumns(session));
  RUN(ImportNormalizesDictionaryAndViews(session));
  RUN(ArrowDictionaryFilters());
  RUN(SearchViewReferences());
  RUN(SearchViewsIgnoringCase());
  RUN(CorruptFileFailsCleanly(session));
  RUN(ReadsUpstreamFixture(fixtures));
  RUN(FixedSizeListsReadAsLists(session, fixtures));
  RUN(UnsupportedDtypeNamesColumn(session, fixtures));
  std::cout << "vortex wrapper tests passed\n";
}
