// SPDX-License-Identifier: MIT
// Sorts of an Arrow table with dictionaries, and joins that hand on its texts. They take the numbers of the dictionary entries, and write
// out the texts of the rows that stay. The answers have to be those for the same table with plain texts.
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "interchange/table_scan.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "show_row.h"
#include "sort.h"
#include "sql/catalog.h"
#include "test_platform.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

namespace {
template <class T>
std::shared_ptr<std::vector<T>> Keep(std::vector<T> values) { return std::make_shared<std::vector<T>>(std::move(values)); }

// The memory of a batch. Each buffer has exactly the bytes that it needs, so that the address sanitizer sees a read behind it.
struct Part {
  std::vector<std::shared_ptr<void>> buffers;
  std::vector<const void*> addresses;
  ArrowArray dictionaries[2]{}, columns[4]{};
  ArrowArray* children[4]{};
};

// Random texts in `d` and `e` as dictionaries, a number `v` that repeats, and the number `i` of the row.
struct Shape {
  size_t rows = 1000, batches = 5;
  int words = 40, longest = 12;
  bool nulls = true;           // There are rows without a text.
  bool entry_nulls = true;     // There are entries without one.
  size_t empty = 1;            // This batch has no entries, and no texts.
  bool small_numbers = false;  // The numbers have 8 bits, and the query makes wider ones from them.
  bool registered = false;     // All numbers are checked before the queries.
  bool unaligned = false;      // Numbers and offsets begin at an odd address, as they may.
};
struct Coded {
  explicit Coded(const Shape& shape, uint32_t seed) : random(seed), registered(shape.registered) {
    schema = Schema{{Field{"d", Type::Utf8, true, {}}, Field{"e", Type::Utf8, true, {}}, Field{"v", Type::Int64, false, {}}, Field{"i", Type::Int64, false, {}}}, {}};
    int64_t row = 0;
    for (size_t b = 0; b < shape.batches; ++b) {
      const auto count = static_cast<int64_t>(b + 1 < shape.batches ? shape.rows / shape.batches : shape.rows - size_t(row));
      parts.push_back(MakePart(shape, row, count, shape.nulls && b == shape.empty));
      row += count;
    }
    rows = uint64_t(row);
    table.schema = schema;
    table.rows = rows;
    table.dictionary_columns = {2, 2, 0, 0};
    const char* format = shape.small_numbers ? "C" : "i";
    table.open = [this, format](std::span<const size_t> wanted) {
      static const auto keep = [](auto* value) { value->release = nullptr; };
      static ArrowSchema text{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, keep, nullptr};
      struct Fields {
        ArrowSchema columns[4];
        ArrowSchema* children[4];
      };
      auto fields = std::make_shared<Fields>();
      const char* const names[]{"d", "e", "v", "i"};
      for (int c = 0; c < 4; ++c) {
        fields->columns[c] = ArrowSchema{c < 2 ? format : "l", names[c], nullptr, c < 2 ? ARROW_FLAG_NULLABLE : 0, 0, nullptr, c < 2 ? &text : nullptr, keep, nullptr};
        fields->children[c] = &fields->columns[c];
      }
      auto out = std::make_shared<interop::ForeignBatches>();
      out->free = [fields](interop::ForeignBatches& all) { all.Free(); };
      out->schema.value = ArrowSchema{"+s", "", nullptr, 0, 4, fields->children, nullptr, keep, nullptr};
      for (const auto& part : parts) {
        static const void* none[1]{nullptr};
        out->arrays.push_back(ArrowArray{part->columns[2].length, 0, 0, 1, 4, none, part->children, nullptr, keep, nullptr});
      }
      out->places = {wanted.begin(), wanted.end()};
      return out;
    };
    table.look = [open = table.open](std::span<const size_t> wanted, std::span<const uint64_t>, uint64_t) { return open(wanted); };
  }
  Coded(const Coded&) = delete;
  Coded& operator=(const Coded&) = delete;

  int Pick(int low, int high) { return std::uniform_int_distribution<int>(low, high)(random); }

  std::unique_ptr<Part> MakePart(const Shape& shape, int64_t first, int64_t count, bool empty) {
    auto part = std::make_unique<Part>();
    static const auto keep = [](ArrowArray* value) { value->release = nullptr; };
    part->addresses.reserve(20);
    const auto add = [&]<class T>(std::vector<T> values) -> const void* {
      const auto kept = Keep(std::move(values));
      part->buffers.push_back(kept);
      return kept->data();
    };
    const auto lists = [&](std::initializer_list<const void*> some) {
      const auto at = part->addresses.size();
      part->addresses.insert(part->addresses.end(), some);
      return part->addresses.data() + at;
    };
    for (int c = 0; c < 2; ++c) {
      // The dictionary leaves out its first entries, and the rows leave out the first numbers.
      const int skipped = Pick(0, 3), before = Pick(0, 9), words = empty ? 0 : shape.words;
      std::string bytes;
      std::vector<int32_t> offsets{0};
      std::vector<uint8_t> valid((skipped + words + 7) / 8);
      for (int w = 0; w < skipped + words; ++w) {
        const bool present = !shape.entry_nulls || Pick(0, 9);
        if (present) bytes += std::string(size_t(Pick(0, shape.longest)), char('a' + w % 26)) + (Pick(0, 9) ? std::to_string(w) : "");
        offsets.push_back(int32_t(bytes.size()));
        valid[size_t(w) / 8] |= uint8_t(present << (w % 8));
      }
      std::vector<int32_t> numbers;
      std::vector<uint8_t> small, row_valid(size_t(before + count + 7) / 8);
      for (int64_t r = 0; r < before + count; ++r) {
        const bool present = r >= before && !empty && (!shape.nulls || Pick(0, 9));
        // There can be anything under a NULL.
        numbers.push_back(present ? Pick(0, words - 1) : 1 << 30);
        small.push_back(uint8_t(present ? numbers.back() : 255));
        row_valid[size_t(r) / 8] |= uint8_t(present << (r % 8));
      }
      const auto add_numbers = [&](std::vector<int32_t> values) -> const void* {
        if (!shape.unaligned) return add(std::move(values));
        std::vector<char> bytes_of(values.size() * sizeof(int32_t) + 1);
        std::memcpy(bytes_of.data() + 1, values.data(), bytes_of.size() - 1);
        return static_cast<const char*>(add(std::move(bytes_of))) + 1;
      };
      const auto* const number_bytes = shape.small_numbers ? add(std::move(small)) : add_numbers(std::move(numbers));
      part->dictionaries[c] = ArrowArray{words, shape.entry_nulls ? -1 : 0, skipped, 3, 0,
                                         lists({shape.entry_nulls ? add(std::move(valid)) : nullptr, add_numbers(std::move(offsets)), add(std::vector<char>(bytes.begin(), bytes.end()))}),
                                         nullptr, nullptr, keep, nullptr};
      part->columns[c] = ArrowArray{count, shape.nulls ? -1 : 0, before, 2, 0, lists({shape.nulls ? add(std::move(row_valid)) : nullptr, number_bytes}),
                                    nullptr, &part->dictionaries[c], keep, nullptr};
    }
    std::vector<int64_t> v, i;
    for (int64_t r = 0; r < count; ++r) {
      v.push_back(Pick(0, 200));
      i.push_back(first + r);
    }
    part->columns[2] = ArrowArray{count, 0, 0, 2, 0, lists({nullptr, add(std::move(v))}), nullptr, nullptr, keep, nullptr};
    part->columns[3] = ArrowArray{count, 0, 0, 2, 0, lists({nullptr, add(std::move(i))}), nullptr, nullptr, keep, nullptr};
    for (int c = 0; c < 4; ++c) part->children[c] = &part->columns[c];
    return part;
  }

  // The table as `name` of this session.
  void AddTo(Session& session, const std::string& name) const {
    const std::shared_ptr<const interop::TableInMemory> as_it_is(std::shared_ptr<void>(), &table);
    if (!registered) return session.RegisterQuery(name, interop::ScanTable(session, as_it_is));
    const auto scan = interop::CaptureRegisteredScan(table.open(std::array<size_t, 4>{0, 1, 2, 3}), schema);
    session.RegisterQuery(name, detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan->plan)));
  }

  std::mt19937 random;
  const bool registered;
  Schema schema;
  uint64_t rows = 0;
  std::vector<std::unique_ptr<Part>> parts;
  interop::TableInMemory table;
};

// Two sessions with the table `t` and a part of it as `u`: one reads it with its dictionaries, the other with plain texts.
struct Both {
  Both(const Coded& coded, const std::shared_ptr<Runtime>& runtime, uint64_t limit = uint64_t{1} << 28)
      : numbers(runtime, limit), texts(runtime, limit) {
    Session maker(MakeTestRuntime({2, 1, uint64_t{1} << 30}));
    coded.AddTo(maker, "t");
    const auto plain = maker.Sql("SELECT * FROM t").Collect();
    CHECK(plain.num_rows() == coded.rows);
    const auto some = maker.Sql("SELECT d AS name, i, v FROM t WHERE i % 3 <> 1 AND i < 700").Collect();
    coded.AddTo(numbers, "t");
    texts.RegisterTable("t", plain);
    for (auto* session : {&numbers, &texts}) session->RegisterTable("u", some);
  }
  static std::vector<std::string> Lines(const Session& session, const std::string& sql) {
    const auto result = session.Sql(sql).Collect();
    std::vector<std::string> lines;
    for (const auto& batch : result.batches())
      for (uint64_t row = 0; row < batch.num_rows(); ++row) lines.push_back(detail::ShowRow(batch, row));
    if (sql.find("ORDER BY") == sql.npos) std::ranges::sort(lines);
    return lines;
  }
  // With `reads`, a step reads some of the texts itself.
  void Check(const std::string& sql, bool reads = false) const {
    auto& written = interop::DictFilterHooks().decoded_texts;
    written.store(0);
    const auto lines = Lines(numbers, sql);
    // Otherwise the scan has written out the texts of all rows, and this test says nothing.
    if (written.load() && !reads) throw std::runtime_error("the scan writes texts out: " + sql);
    if (lines != Lines(texts, sql)) throw std::runtime_error("another answer than with plain texts: " + sql);
  }
  static detail::RowSums Sums(const Session& session, const std::string& sql) {
    const auto result = session.Sql(sql).Collect();
    detail::RowSums sums;
    for (const auto& batch : result.batches()) sums.Add(batch);
    return sums;
  }
  Session numbers, texts;
};

const std::vector<std::string> kSorts{
    "SELECT i, d, e FROM t ORDER BY v, i LIMIT 40",
    "SELECT d, v, d AS again FROM t ORDER BY v DESC, i LIMIT 7 OFFSET 90",
    "SELECT d, e, i FROM t ORDER BY v, i",
    "SELECT e FROM t WHERE v % 3 = 1 ORDER BY i DESC",
    "SELECT d, e FROM t ORDER BY v, i LIMIT 500",
    "SELECT DISTINCT ON (v) v, d, e FROM t ORDER BY v, i",
    "SELECT upper(e) AS x, d FROM (SELECT d, e, i FROM t ORDER BY v, i LIMIT 100) q ORDER BY i",
    // The texts are keys.
    "SELECT d, e, i FROM t ORDER BY d, i LIMIT 50",
    "SELECT d, i FROM t ORDER BY d DESC NULLS LAST, i LIMIT 50 OFFSET 30",
    "SELECT e, i FROM t ORDER BY e NULLS FIRST, i DESC",
    "SELECT e, d, i FROM t ORDER BY v, e DESC, i",
    "SELECT i FROM t ORDER BY d, e, i LIMIT 600",
    "SELECT DISTINCT ON (d) d, e, i FROM t ORDER BY d, i DESC",
    "SELECT d, i, n FROM (SELECT d, i, row_number() OVER (PARTITION BY d ORDER BY e, i) AS n FROM t) q ORDER BY i",
};
const std::vector<std::string> kJoins{
    "SELECT t.d, t.e, u.v, t.i FROM t JOIN u ON t.i = u.i",
    "SELECT t.d, t.i, u.name FROM t LEFT JOIN u ON t.i = u.i",
    "SELECT t.d, t.i, u.name FROM t LEFT JOIN u ON t.i = u.i AND u.v > t.v",
    "SELECT t.d, t.e, u.i FROM t JOIN u ON t.v = u.v AND t.i < 300 AND u.i < 300",
    "SELECT d, e, i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.i = t.i)",
    "SELECT d, e, i FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.i = t.i)",
    "SELECT d, e, i FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.i = t.i + 100000)",
    "SELECT t.d, t.i, q.most FROM t CROSS JOIN (SELECT max(i) AS most FROM u) q",
    // The join hands the numbers on to a sort, also through a filter or another join. And a key goes out beside the texts for the sort.
    "SELECT t.d, t.e, u.v, t.i FROM t JOIN u ON t.i = u.i ORDER BY t.v, t.i",
    "SELECT d, e, i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.name = t.d) ORDER BY v, i",
    "SELECT d, e, i FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.name = t.d AND u.v = t.v) ORDER BY i DESC",
    "SELECT t.d, t.e, u.name, t.i FROM t LEFT JOIN u ON t.i = u.i WHERE u.v IS NULL OR u.v > t.v ORDER BY t.i DESC",
    "SELECT t.d, t.e, u.v, t.i FROM t FULL JOIN u ON t.i = u.i AND t.d = u.name ORDER BY t.i, u.i LIMIT 300",
    "SELECT t.d, t.e, a.v, b.name, t.i + 1 AS j FROM t JOIN u a ON t.i = a.i LEFT JOIN u b ON t.v = b.i ORDER BY j",
};

// Here the join reads a text, or the step before it does, or a condition looks at the entries.
const std::vector<std::string> kReads{
    "SELECT t.d, t.e, t.i FROM t JOIN u ON t.i = u.i AND t.d = u.name",
    "SELECT t.d, t.e, u.v FROM t JOIN u ON t.d = u.name AND t.i % 50 = 3",
    "SELECT t.d, octet_length(t.d) AS l, t.e, t.e || t.d AS x, t.i FROM t JOIN u ON t.i = u.i ORDER BY l, x, t.i",
    "SELECT t.d, t.e, u.name, t.i FROM t LEFT JOIN u ON t.i = u.i AND t.e > u.name",
    "SELECT q.d, q.x, q.y, q.z, u.v FROM (SELECT d, d || e AS x, length(d) AS y, d LIKE '%1%' AS z, i FROM t) q JOIN u ON q.i = u.i",
    "SELECT t.d, count(*) AS n FROM t JOIN u ON t.i = u.i GROUP BY t.d",
    "SELECT i, d, octet_length(d) AS o FROM t WHERE octet_length(d) > 3 ORDER BY i LIMIT 40",
    "SELECT count(*) AS n, sum(i) AS s FROM t WHERE d <> e AND d LIKE '%2%' AND e >= d",
    "SELECT i, d, e FROM t WHERE octet_length(d) < octet_length(e) ORDER BY i LIMIT 40",
    "SELECT d, count(*) AS n FROM t WHERE d <> e AND d || e > 'x2' GROUP BY d",
};

// What is computed from a text with a LIMIT above is computed for the rows that stay. And a condition can compare two texts as they are.
const std::vector<std::string> kComputed{
    "SELECT i, d, octet_length(d) AS o FROM t ORDER BY i LIMIT 40",
    "SELECT i, e, upper(e) AS x, d LIKE '%1%' AS y FROM t ORDER BY v, i LIMIT 40",
    "SELECT i, upper(d) || e AS x FROM t WHERE v % 3 = 1 ORDER BY i DESC LIMIT 40 OFFSET 5",
    "SELECT i, d, e FROM t WHERE d < e ORDER BY i DESC LIMIT 15",
    "SELECT count(*) AS n, sum(i) AS s FROM t WHERE d = e",
};

void TheSameRowsAsPlainTexts(size_t threads) {
  auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30});
  uint32_t seed = 0;
  // One thread takes every other one of these tables, and four threads take the rest.
  for (const Shape& shape : {Shape{}, Shape{.entry_nulls = false, .empty = 0}, Shape{.small_numbers = true}, Shape{.nulls = false, .entry_nulls = false},
                             Shape{.entry_nulls = false, .registered = true}, Shape{.entry_nulls = false, .empty = 0, .small_numbers = true, .registered = true}}) {
    if (++seed % 2 != threads % 2) continue;
    const Coded coded(shape, seed);
    const Both both(coded, runtime);
    for (const auto* list : {&kSorts, &kJoins, &kComputed})
      for (const auto& sql : *list) both.Check(sql);
    for (const auto& sql : kReads) both.Check(sql, true);
  }
}

// A text that comes as a number is no more work than a number. So these queries take no more threads than one over a number, and the others
// take all, because nobody knows how long their texts are. Nobody reads a row for that, and these tables have none to give.
void NumbersTakeFewThreads() {
  Session session(MakeTestRuntime({32, 1, uint64_t{1} << 30}), uint64_t{1} << 28);
  const uint64_t in_tests = detail::RowsPerContext().exchange(detail::kRowsPerContext);  // after the runtime, which changes it
  const Schema schema{{Field{"d", Type::Utf8, true, {}}, Field{"e", Type::Utf8, true, {}}, Field{"v", Type::Int64, false, {}}, Field{"i", Type::Int64, false, {}}}, {}};
  const auto no_rows = [](auto&&...) -> std::shared_ptr<const interop::ForeignBatches> { throw std::logic_error("a query is not run here"); };
  const auto add = [&](const std::string& name, uint64_t rows, uint8_t texts) {
    session.RegisterQuery(name, interop::ScanTable(session, std::make_shared<const interop::TableInMemory>(interop::TableInMemory{
        .schema = schema, .rows = rows, .dictionary_columns = {texts, texts, 0, 0}, .open = no_rows, .look = no_rows})));
  };
  add("t", 100000, 2);
  add("u", 1, 2);  // so that a join has no more pairs than `t` has rows
  add("other", 100000, 1);  // The numbers of its dictionaries cannot go on.
  const auto threads = [&](const std::string& sql) { return detail::InputContexts(detail::QueryAccess::Data(session.Sql(sql)), {}); };
  const auto few = threads("SELECT v, count(*) AS n FROM t GROUP BY v");
  CHECK(few == 4);
  for (const std::string sql : {"SELECT d, count(*) AS n FROM t GROUP BY d", "SELECT v, max(d) AS m, count(e) AS n FROM t GROUP BY v", "SELECT i, d FROM t ORDER BY i LIMIT 10",
                                "SELECT i FROM t WHERE d = 'x1' AND e LIKE '%2%'", "SELECT count(*) AS n FROM (SELECT d, i FROM t WHERE upper(d) <> 'X') q",
                                "SELECT d, max(i) AS m FROM (SELECT d, i FROM t ORDER BY i LIMIT 50000) q GROUP BY d"})
    if (threads(sql) != few) throw std::runtime_error(std::to_string(threads(sql)) + " threads: " + sql);
  for (const std::string sql : {
           "SELECT d, i FROM t", "SELECT d, i FROM t ORDER BY i", "SELECT d, i FROM t ORDER BY i LIMIT 50000",  // These return many texts.
           "SELECT max(upper(d)) AS m FROM t", "SELECT upper(d) AS k, count(*) AS n FROM t GROUP BY k", "SELECT max(d) FILTER (WHERE upper(d) > 'X') AS m FROM t",
           "SELECT max(upper(d)) AS m FROM (SELECT d, i FROM t ORDER BY i LIMIT 50000) q",
           "SELECT max(n) AS m FROM (SELECT arg_max(i, d) OVER (PARTITION BY v) AS n FROM t) q",
           // Here the scan tests each row, or makes long texts.
           "SELECT i FROM t WHERE d || e > 'x' LIMIT 10", "SELECT count(*) AS n FROM t WHERE d || d > 'x'", "SELECT count(*) AS n FROM t WHERE CAST(d AS BIGINT) > 5",
           "SELECT count(*) AS n FROM t WHERE d < e",
           "SELECT count(*) AS n FROM (SELECT d, i FROM t ORDER BY i LIMIT 50000) q WHERE upper(d) <> 'X'",
           "SELECT d, count(*) AS n FROM other GROUP BY d", "SELECT count(*) AS n FROM other WHERE d = 'x1'",
           // A join or a UNION gives texts to the next step.
           "SELECT d, count(*) AS n FROM (SELECT d FROM t UNION ALL SELECT d FROM t) q GROUP BY d",
           "SELECT count(*) AS n FROM (SELECT d, count(*) AS n FROM t GROUP BY d) q JOIN u ON q.n = u.i AND q.d || u.d > 'x'"})
    if (threads(sql) <= few) throw std::runtime_error(std::to_string(threads(sql)) + " threads: " + sql);
  detail::RowsPerContext() = in_tests;
}

// The scan writes texts out and tells how long they were. From that the query finds how many rows fit into the next step. If a scan does
// not tell it, a step soon has only a row or two, and these queries take thousands of steps.
void StepsByTheLengthOfTheTexts() {
  auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 20000, .batches = 1, .words = 30, .longest = 900, .nulls = false, .entry_nulls = false, .empty = 9}, 61);
  const Both both(coded, runtime);
  for (const std::string sql : {
           "SELECT d, i FROM t ORDER BY octet_length(d), i LIMIT 50",
           "SELECT d, i FROM t WHERE i % 2 = 0 ORDER BY octet_length(d), i LIMIT 50",
           "SELECT i FROM t WHERE starts_with(d, e) OR i > 5 ORDER BY v, i LIMIT 50",
           "SELECT d, i FROM t WHERE starts_with(d, e) OR i > 5 ORDER BY octet_length(d), i LIMIT 50",
           "SELECT d, e, i FROM t WHERE starts_with(d, e) OR i % 7 > 5 ORDER BY octet_length(d || e), i LIMIT 50",
           "SELECT d, i FROM t WHERE upper(d) <> 'X' AND i % 3 = 0 ORDER BY octet_length(d), i LIMIT 50",
           "SELECT i, CASE WHEN i < 100 THEN repeat(d, 30) ELSE d END AS a FROM t ORDER BY octet_length(a), i LIMIT 50",
           "SELECT v % 5 AS k, max(upper(d)) AS m FROM t GROUP BY k ORDER BY k",
           "SELECT v % 5 AS k, max(upper(d)) AS m FROM t WHERE d <> e GROUP BY k ORDER BY k",
           "SELECT t.i, t.d, u.v FROM t LEFT JOIN u ON upper(t.d) = u.name AND t.i = u.i ORDER BY t.v, t.i LIMIT 50",
       }) {
    const auto profile = both.numbers.Sql(sql).Collect({.memory_limit = uint64_t{6} << 20, .profile = true}).profile();
    uint64_t steps = 0;
    for (const auto& op : profile->operators)
      if (op.name == "ArrowScan") steps += op.batches_out;
    if (!steps || steps > 300) throw std::runtime_error(std::to_string(steps) + " steps: " + sql);
    both.Check(sql, true);
  }
}

// A table made of these rows has the texts, and the numbers beside them. Batches with dictionaries of their own keep these.
void TablesKeepTheNumbers() {
  auto runtime = MakeTestRuntime({2, 1, uint64_t{1} << 30});
  uint32_t seed = 50;
  for (const Shape& shape : {Shape{}, Shape{.entry_nulls = false, .registered = true}, Shape{.empty = 0, .small_numbers = true}, Shape{.entry_nulls = false, .unaligned = true}}) {
    const Coded coded(shape, ++seed);
    const Both both(coded, runtime);
    const auto run = [&](const std::string& sql) {
      for (const auto* session : {&both.numbers, &both.texts}) (void)const_cast<Session*>(session)->Execute(sql);
    };
    run("CREATE TABLE s AS SELECT * FROM t");
    const auto stored = std::get<detail::TableCatalogEntry>(detail::CatalogAccess::Get(both.numbers)->database->Lookup("main", "s")->payload).table;
    size_t numbered = 0;
    for (const auto& batch : stored.batches()) numbered += detail::TextEntriesOf(detail::Columns(batch)[0]) != nullptr;
    CHECK(numbered + 1 >= stored.batches().size());  // One has no texts.
    run("INSERT INTO s SELECT * FROM t WHERE i < 150; DELETE FROM s WHERE i % 11 = 3; UPDATE s SET d = e WHERE v % 7 = 2");
    for (const std::string sql : {"SELECT * FROM s", "SELECT d, e, count(*) AS n FROM s GROUP BY d, e", "SELECT max(d) AS a, min(e) AS b, count(d) AS c FROM s",
                                  "SELECT s.d, count(*) AS n FROM s JOIN u ON s.d = u.name WHERE s.e <> 'x' GROUP BY s.d", "SELECT d, e, i FROM s ORDER BY d, e, i, v LIMIT 30"})
      both.Check(sql, true);
  }
}

// Some rows are longer than a block of a file, and those go to disk without a copy of their texts. With `heaps`, each thread has best rows
// of its own, and with a full sort or one thread they are all together.
void SortsThatWriteToDisk(size_t threads, bool heaps) {
  const auto directory = MakeTestDirectory("dictionary-rows");
  const auto least = detail::HeapsBytes().exchange(heaps ? 1 << 20 : 1 << 30);
  auto runtime = MakeTestRuntime({threads, 1, uint64_t{1} << 30, directory});
  {
    const Coded coded({.rows = 80, .batches = 3, .words = 10, .longest = 90000, .entry_nulls = false}, 11);
    const Both both(coded, runtime, uint64_t{6} << 20);
    // The result is short, but the sort in the middle has to keep the whole rows. Of these, only the computed text takes memory. It is a
    // key, or else it would be computed for the rows that stay only.
    for (const std::string order : {"v DESC, i, wide LIMIT 40", "e DESC, i, wide LIMIT 40", "v, i, wide", "d, i, wide"}) {
      if (heaps && order.find("LIMIT") == order.npos) break;  // These have no heaps.
      const auto sql = "SELECT i, substr(d, 1, 9) AS x, octet_length(e) AS y, octet_length(wide) AS z FROM (SELECT * FROM (SELECT d, e, v, i, "
                       "repeat('x', 80000) || i AS wide FROM t) w ORDER BY " + order + ") q ORDER BY i";
      both.Check(sql);
      const auto profile = both.numbers.Sql(sql).Collect({.profile = true}).profile();
      CHECK(profile->total_spilled_bytes > 0);
      if (order.find("LIMIT") == order.npos) continue;
      // One heap puts its rows in order before it writes them. Those of several threads write first, and one sort goes on from there.
      const auto first = [&](std::string_view step) {
        uint64_t start = UINT64_MAX;
        for (const auto& span : profile->spans) if (span.name == step) start = std::min(start, span.start_ns);
        return start;
      };
      CHECK((first("Sort.SpillRun") < first("TopK.Order")) == heaps);
    }
  }
  detail::HeapsBytes() = least;
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
}

// A heap of best rows lets go of the batches with the texts that the scan has written out. Of these rows, the texts take about 20 MB.
void BestRowsLeaveTheirBatches() {
  const Coded coded({.rows = 50000, .batches = 1, .words = 50, .longest = 400, .nulls = false, .entry_nulls = false, .empty = 9}, 81);
  for (const size_t threads : {1, 4}) {
    const Both both(coded, MakeTestRuntime({threads, 1, uint64_t{1} << 30}), uint64_t{6} << 20);
    for (const std::string sql : {"SELECT d, e, i, v FROM t ORDER BY octet_length(d), i LIMIT 1000", "SELECT i, upper(e) AS x FROM t ORDER BY d || e DESC, i LIMIT 1000"})
      both.Check(sql, true);
  }
}

void JoinsThatWriteToDisk() {
  const auto directory = MakeTestDirectory("dictionary-rows");
  auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30, directory});
  {
    const Coded coded({}, 31);
    const Both both(coded, runtime, uint64_t{8} << 20);
    const detail::JoinsGoToDisk always;
    for (const auto& sql : kJoins) both.Check(sql);
    CHECK(both.numbers.Sql(kJoins.front()).Collect({.profile = true}).profile()->total_spilled_bytes > 0);
  }
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
}

// The numbers of a table stay where they are, and a result refers to them. These limits have room for the texts, but not for a copy of the
// two numbers of each row beside them.
void JoinsHandOnTheOtherColumns() {
  auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 100000, .batches = 1, .words = 5, .longest = 0, .nulls = false, .entry_nulls = false}, 21);
  const uint64_t copies = coded.rows * 2 * sizeof(int64_t);
  for (const auto& [sql, limit] : {std::pair("SELECT d, i, v FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.i = t.i + 100000)", copies),
                                   std::pair("SELECT t.d, t.i, t.v, u.v AS x FROM t LEFT JOIN u ON t.i = u.i", copies + coded.rows * sizeof(int64_t))}) {
    const Both both(coded, runtime, limit);
    const auto sums = Both::Sums(both.numbers, sql);
    CHECK(sums.rows == coded.rows && sums.SameRows(Both::Sums(both.texts, sql)));
  }
}

// With little memory the scan takes few rows at a time if their texts are long. But here only the numbers of the texts go through the join to
// the sort or the grouping, and a row of those is short.
void LongTextsDoNotMakeShortSteps() {
  auto runtime = MakeTestRuntime({4, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 40000, .batches = 1, .words = 30, .longest = 900, .nulls = false, .entry_nulls = false, .empty = 9}, 61);
  const Both both(coded, runtime);
  const auto check = [&](const std::string& sql, bool few) {
    const auto profile = both.numbers.Sql(sql).Collect({.memory_limit = uint64_t{6} << 20, .profile = true}).profile();
    uint64_t steps = 0;
    for (const auto& op : profile->operators)
      if (op.name == "ArrowScan") steps += op.batches_out;
    if (!steps || (steps <= 30) != few) throw std::runtime_error(std::to_string(steps) + " steps: " + sql);
    both.Check(sql, true);
  };
  check("SELECT i FROM (SELECT d, i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.name = t.d) ORDER BY v, i LIMIT 50) q WHERE d > ''", true);
  check("SELECT t.i, t.d FROM t LEFT JOIN u ON t.i = u.i ORDER BY t.v, t.i LIMIT 50", true);
  check("SELECT t.d, count(*) AS n FROM t LEFT JOIN u ON t.i = u.i GROUP BY t.d ORDER BY n, t.d LIMIT 5", true);
  check("SELECT d, i FROM t WHERE d <> 'x' AND EXISTS (SELECT 1 FROM u WHERE u.name = t.d) ORDER BY v, i LIMIT 50", true);
  // These joins write out the text of each row. So they get only a few rows at a time.
  check("SELECT t.v % 5 AS k, max(t.d || coalesce(u.v, 0)) AS m FROM t LEFT JOIN u ON t.i = u.i GROUP BY k ORDER BY k", false);
  check("SELECT t.i, t.d || 'x' AS e FROM t LEFT JOIN u ON t.i = u.i ORDER BY t.v, t.i LIMIT 50", false);
}

// The texts of all rows have about 20 MB. The sort has to keep all rows, but the result does not.
void SortsTakeNumbersFromJoins() {
  auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const Coded coded({.rows = 100000, .batches = 1, .words = 50, .longest = 400, .nulls = false, .entry_nulls = false}, 41);
  const Both both(coded, runtime);
  for (const std::string sql : {"SELECT t.d, t.i, u.v FROM t LEFT JOIN u ON t.i = u.i ORDER BY t.v, t.i",
                                "SELECT d, i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.name = t.d) ORDER BY v, i",
                                "SELECT t.d, t.i, a.v FROM t LEFT JOIN u a ON t.i = a.i AND t.d = a.name LEFT JOIN u b ON t.i = b.i ORDER BY t.v, t.i"}) {
    detail::RowSums sums;
    auto stream = both.numbers.Sql(sql).Stream({.memory_limit = uint64_t{12} << 20});
    while (const auto batch = stream.Next()) sums.Add(*batch);
    CHECK(sums.SameRows(Both::Sums(both.texts, sql)));
  }
}

// The scan borrows the numbers of each batch from the application and gives them back after it. That is no news for those who sleep. So
// each context takes its batches, looks once more at the end, and nobody is woken in between. With 64 threads and as many batches, most
// threads slept and were woken after each batch.
void ABatchThatIsDoneWakesNobody() {
  constexpr size_t contexts = 32, batches = 24;
  const Coded coded({.rows = 2000 * batches, .batches = batches}, 7);
  const auto [runtime, order] = ChosenOrder::Make({contexts, 1, uint64_t{1} << 30});
  Session session(runtime, 1 << 28);
  coded.AddTo(session, "t");
  for (const std::string sql : {"SELECT i, d FROM t WHERE v % 3 = 0", "SELECT d, count(*) AS n FROM t GROUP BY d"})
    for (uint64_t seed = 0; seed < 10; ++seed) {
      order->Seed(seed);
      const auto before = order->steps();
      auto result = detail::QueryAccess::StartCollect(session.Sql(sql));
      CHECK(order->waiting() == contexts);
      order->RunAll();
      CHECK(result.WaitFor(std::chrono::milliseconds(0)) && result.Finish().num_rows());
      order->RunAll();
      const auto steps = order->steps() - before;
      if (steps > 2 * contexts + 2) throw std::runtime_error(std::to_string(steps) + " steps of " + std::to_string(contexts) + " contexts: " + sql);
    }
}
}  // namespace

int main() {
  try {
    RUN(TheSameRowsAsPlainTexts(1));
    RUN(TheSameRowsAsPlainTexts(4));
    RUN(NumbersTakeFewThreads());
    RUN(StepsByTheLengthOfTheTexts());
    RUN(TablesKeepTheNumbers());
    RUN(SortsThatWriteToDisk(1, false));
    RUN(SortsThatWriteToDisk(4, false));
    RUN(SortsThatWriteToDisk(4, true));
    RUN(BestRowsLeaveTheirBatches());
    RUN(JoinsThatWriteToDisk());
    RUN(JoinsHandOnTheOtherColumns());
    RUN(SortsTakeNumbersFromJoins());
    RUN(LongTextsDoNotMakeShortSteps());
    RUN(ABatchThatIsDoneWakesNobody());
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
