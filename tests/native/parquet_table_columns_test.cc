// SPDX-License-Identifier: MIT
// Scans with the columns of a table, whose files are from different times and call the columns otherwise.
#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet_field_ids.h"
#include "parquet_files.h"
#include "quixote/c_abi.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
struct Fixture {
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-table");
  Session session{MakeTestRuntime({4, 2, 512 << 20})};
  int files = 0;
  ~Fixture() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  std::string Write(const std::string& sql) {
    const auto path = (dir / ("f" + std::to_string(files++) + ".parquet")).string();
    WriteParquet(session.Sql(sql), path, {.row_group_rows = 700, .page_rows = 100});
    return path;
  }
  std::shared_ptr<const Bytes> File(const std::string& sql, const Ids& ids) { return WithIds(*Load(Write(sql)), ids); }
  std::vector<std::string> Ask(const std::string& sql) { return Rows(session.Sql(sql).Collect()); }
};
bool Has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

const char* const kQueries[] = {
    "SELECT * FROM t ORDER BY id, price",
    "SELECT count(*), sum(id), min(price), max(price), count(price), max(note) FROM t",
    "SELECT count(*), min(note), max(id) FROM t",
    "SELECT id, note FROM t WHERE price < 40 AND note LIKE '%1%' ORDER BY id",
    "SELECT id, price FROM t WHERE id BETWEEN 650 AND 1500 AND price IS NOT NULL ORDER BY id",
    "SELECT note, count(*), sum(price) FROM t GROUP BY note ORDER BY note",
    "SELECT id, note, price FROM t ORDER BY price DESC NULLS LAST, id LIMIT 8",
    "SELECT count(*), sum(a.price) FROM t a JOIN t b ON a.id = b.id WHERE b.price < 100",
};

// The first files call the price `note` and the note `price`. A scan by name would swap them, or fail.
void ColumnsKeepTheirIdUnderAnotherName() {
  Fixture f;
  const auto rows = [](int from, int to) {
    return " FROM (SELECT range AS id, CASE WHEN range % 9 = 0 THEN NULL ELSE range * 7919 % 1000 END AS a,"
           " 'n' || CAST(range % 23 AS VARCHAR) AS b FROM range(" + std::to_string(from) + ", " + std::to_string(to) + ")) ORDER BY id";
  };
  const auto old = f.File("SELECT a AS note, id, b AS price, id * 2 AS dropped" + rows(0, 1000), {{"note", 7}, {"id", 1}, {"price", 3}, {"dropped", 5}});
  const auto middle = f.File("SELECT id AS key, b AS note, a AS price" + rows(1000, 1500), {{"key", 1}, {"price", 7}, {"note", 3}});
  const auto recent = f.File("SELECT b AS note, a AS price, id" + rows(1500, 2600), {{"id", 1}, {"price", 7}, {"note", 3}});
  const auto on_disk = (f.dir / "recent.parquet").string();
  {
    std::ofstream out(on_disk, std::ios::binary);
    out.write(reinterpret_cast<const char*>(recent->data()), static_cast<std::streamsize>(recent->size()));
  }
  const std::vector<ParquetColumn> columns{
      {.name = "id", .type = Type::Int64, .field_ids = {1}},
      {.name = "note", .type = Type::Utf8, .field_ids = {3}},
      {.name = "price", .type = Type::Int64, .field_ids = {7}}};
  const auto whole = f.Write("SELECT id, b AS note, a AS price" + rows(0, 2600));
  const auto fewer = f.Write("SELECT id, b AS note, a AS price FROM (SELECT * FROM (SELECT id, a, b" + rows(0, 2600) + ") WHERE id < 100 OR id >= 1200)");
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 2, 512 << 20}));
    for (const bool hides : {false, true}) {
      session.RegisterQuery("t", ScanParquet(session, hides ? fewer : whole));
      std::vector<std::vector<std::string>> want;
      for (const auto* sql : kQueries) want.push_back(Rows(session.Sql(sql).Collect()));
      std::vector<ParquetFile> files{InMemory(old), InMemory(middle), {.path = on_disk}};
      if (hides) {
        files[0].hidden = {{100, 1000}};
        files[1].hidden = {{0, 200}};
      }
      const auto scan = ScanParquet(session, files, {.columns = columns});
      CHECK((scan.schema() == Schema{{{"id", Type::Int64, true}, {"note", Type::Utf8, true}, {"price", Type::Int64, true}}, {}}));
      session.RegisterQuery("t", scan);
      for (size_t q = 0; q < std::size(kQueries); ++q) {
        const auto got = Rows(session.Sql(kQueries[q]).Collect());
        if (got != want[q]) throw std::runtime_error(std::string(kQueries[q]) + ": " + (got.empty() ? "nothing" : got.front()));
      }
    }
  }
}

std::string FailsWith(Fixture& f, std::vector<ParquetFile> files, std::vector<ParquetColumn> columns) {
  return Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(f.session, std::move(files), {.columns = std::move(columns)}); });
}

// Nothing but the IDs differs between these files: neither names nor types nor places.
void OnlyTheIdsDecide() {
  Fixture f;
  const std::string sql = "SELECT CAST(11 AS BIGINT) AS x, CAST(99 AS BIGINT) AS y FROM range(0, 2)";
  const auto one = InMemory(f.File(sql, {{"x", 1}, {"y", 2}})), other = InMemory(f.File(sql, {{"x", 2}, {"y", 1}}));
  f.session.RegisterQuery("t", ScanParquet(f.session, {one, one, other, other, one}, {.columns = {
      {.name = "a", .type = Type::Int64, .field_ids = {1}}, {.name = "b", .type = Type::Int64, .field_ids = {2}}}}));
  const std::vector<std::string> as_one(2, "11|99"), as_other(2, "99|11");
  auto want = as_one;
  for (const auto& next : {as_one, as_other, as_other, as_one}) want.insert(want.end(), next.begin(), next.end());
  CHECK(f.Ask("SELECT a, b FROM t") == want);
  CHECK(f.Ask("SELECT a, b FROM t WHERE a = 99") == std::vector<std::string>(4, "99|11"));
  CHECK(f.Ask("SELECT sum(a), sum(b), count(*) FROM t WHERE b > 50") == std::vector<std::string>{"66|594|6"});
}

// Each of these could give the values of another column.
void ADoubtIsAnError() {
  Fixture f;
  const std::string sql = "SELECT range AS id, range * 10 AS price FROM range(0, 5)";
  const ParquetColumn id{.name = "id", .type = Type::Int64, .field_ids = {1}}, price{.name = "price", .type = Type::Int64, .field_ids = {9}};
  const auto good = f.File(sql, {{"id", 1}, {"price", 9}});
  f.session.RegisterQuery("t", ScanParquet(f.session, {InMemory(good)}, {.columns = {price, id}}));
  CHECK(f.Ask("SELECT * FROM t") == (std::vector<std::string>{"0|0", "10|1", "20|2", "30|3", "40|4"}));
  // The price was dropped and added again: here it is still the old one.
  auto message = FailsWith(f, {InMemory(good), InMemory(f.File(sql, {{"id", 1}, {"price", 2}}), "old file")}, {id, price});
  CHECK(Has(message, "'price'") && Has(message, "9") && Has(message, "old file"));
  // A file from outside. Its price could be either.
  CHECK(Has(FailsWith(f, {InMemory(f.File(sql, {}))}, {id, price}), "no field IDs"));
  CHECK(Has(FailsWith(f, {InMemory(f.File(sql, {{"id", -1}, {"price", -1}}))}, {id, price}), "no field IDs"));
  CHECK(Has(FailsWith(f, {InMemory(f.File(sql, {{"id", 1}}))}, {id, price}), "some have none"));
  // Another column without an ID does not matter if the one that is asked for is there.
  CHECK(Rows(ScanParquet(f.session, {InMemory(f.File(sql, {{"id", 1}}))}, {.columns = {id}}).Collect()) ==
        (std::vector<std::string>{"0", "1", "2", "3", "4"}));
  CHECK(Has(FailsWith(f, {InMemory(f.File(sql, {{"id", 9}, {"price", 9}}))}, {price}), "two fields have the field ID 9"));
  CHECK(Has(FailsWith(f, {InMemory(f.File("SELECT range AS id, struct_pack(price := range) AS st FROM range(0, 5)", {{"id", 1}, {"st", 2}, {"st.price", 9}}))},
                      {id, price}), "inside another one"));
  // Another type.
  message = FailsWith(f, {InMemory(f.File("SELECT range AS id, CAST(range AS DOUBLE) AS cost FROM range(0, 5)", {{"id", 1}, {"cost", 9}}))}, {id, price});
  CHECK(Has(message, "int64") && Has(message, "float64") && Has(message, "'cost'"));
}

void FieldsInsideAColumnHaveIdsToo() {
  Fixture f;
  const std::string sql = "SELECT id, struct_pack(x := id * 2, y := 'y' || CAST(id AS VARCHAR)) AS st, l"
      " FROM (SELECT range AS id FROM range(0, 1500)) r JOIN (SELECT id AS i, list(v ORDER BY v) AS l FROM"
      " (SELECT range AS id, range AS v FROM range(0, 1500) UNION ALL SELECT range, range + 1 FROM range(0, 1500)) GROUP BY id) ON id = i ORDER BY id";
  const Ids ids{{"id", 1}, {"st", 2}, {"st.x", 3}, {"st.y", 4}, {"l", 5}, {"l.list.element", 6}};
  const auto types = ScanParquet(f.session, f.Write(sql)).schema();
  const auto columns = [&](std::vector<int32_t> st, std::vector<int32_t> l) {
    return std::vector<ParquetColumn>{{.name = "list", .type = types.fields[2].type, .field_ids = std::move(l)},
                                      {.name = "pair", .type = types.fields[1].type, .field_ids = std::move(st)}};
  };
  const auto file = f.File(sql, ids);
  f.session.RegisterQuery("t", ScanParquet(f.session, {InMemory(file), InMemory(file)}, {.columns = columns({2, 3, 4}, {5, 6})}));
  CHECK(f.Ask("SELECT count(*), sum(pair.x), max(pair.y), sum(list[2]) FROM t WHERE pair.x >= 100") ==
        std::vector<std::string>{"2900|4492100|y999|2248950"});
  // The field x was replaced by another one with the same name and type.
  auto message = FailsWith(f, {InMemory(file, "the file")}, columns({2, 30, 4}, {5, 6}));
  CHECK(Has(message, "'pair.x' of the table has the field ID 30, and the field 'st.x' has 3") && Has(message, "the file"));
  CHECK(Has(FailsWith(f, {InMemory(file)}, columns({2, 3, 4}, {5, 60})), "'list.item' of the table has the field ID 60"));
  CHECK(Has(FailsWith(f, {InMemory(f.File(sql, {{"id", 1}, {"st", 2}, {"st.y", 4}, {"l", 5}}))}, columns({2, 3, 4}, {5, 6})), "has none"));
  // As many as the type has fields.
  CHECK(Has(FailsWith(f, {}, columns({2}, {5, 6})), "3 field IDs"));

  const auto as = [&](Type type, std::string name) {
    const std::string root = type.is_list() ? "l" : "st";
    return std::pair(std::vector<ParquetFile>{InMemory(file)},
                     std::vector<ParquetColumn>{{.name = std::move(name), .type = std::move(type), .field_ids = root == "l" ? std::vector{5, 6} : std::vector{2, 3, 4}}});
  };
  const auto fails = [&](Type type) {
    auto [files, wanted] = as(std::move(type), "c");
    return FailsWith(f, std::move(files), std::move(wanted));
  };
  CHECK(Has(fails(Type::Struct({{"x", Type::Int64, false}, {"y", Type::Utf8}})), "'c.x' of the table is not nullable"));
  CHECK(Has(fails(Type::Struct({{"x", Type::Float64}, {"y", Type::Utf8}})), "'c.x' of the table is float64, and the field 'st.x' is int64"));
  CHECK(Has(fails(Type::Struct({{"z", Type::Int64}, {"y", Type::Utf8}})), "struct<z: int64"));
  // The table names the items of its lists, and its types can carry metadata, which no file has.
  const auto item = Type::List(Field{"entry", Type::Int64, true, {{"from", "a catalog"}}});
  auto [files, wanted] = as(item, "c");
  const auto scan = ScanParquet(f.session, std::move(files), {.columns = std::move(wanted)});
  CHECK(scan.schema().fields[0].type == item);
  f.session.RegisterQuery("t", scan);
  CHECK(f.Ask("SELECT sum(c[1]), sum(c[2]) FROM t") == std::vector<std::string>{"1124250|1125750"});
}

// Without columns of a table, files find each other by name. If one of them has both a and A, each is a column of its own, and NULL
// where a file has only the other one. Else both are one column.
void NamesInOtherLetters() {
  Fixture f;
  using Names = std::vector<std::string>;
  const std::vector<Names> sets{{}, {"a"}, {"A"}, {"a", "A"}, {"A", "a"}};
  // The types differ in how many bytes they have, so that the column of another name would not even have the right size.
  const std::pair<Type, Type> types[]{{Type::Int32, Type::Float64}, {Type::Int64, Type::Float32}};
  for (const auto& first : sets) for (const auto& second : sets) for (const bool turned : {false, true}) {
    const auto value = [](size_t file, const std::string& name) { return static_cast<int64_t>((file + 1) * 10 + (name == "A" ? 1 : 0)); };
    std::vector<ParquetFile> files;
    for (const auto* names : {&first, &second}) {
      const auto number = files.size();
      const auto& [one, other] = types[number ^ size_t{turned}];
      std::vector<Expr> columns{Lit(static_cast<int64_t>(number)).Alias("k")};
      for (const auto& name : *names) columns.push_back(Lit(value(number, name)).Cast(name == "a" ? one : other).Alias(name));
      files.push_back({.path = (f.dir / ("l" + std::to_string(f.files++) + ".parquet")).string()});
      WriteParquet(f.session.Sql("SELECT 1 AS one").Select(columns), files.back().path);
    }
    const bool apart = first.size() == 2 || second.size() == 2;
    Names expected;
    for (const auto* names : {&first, &second})
      for (const auto& name : *names)
        if (std::ranges::find(expected, name) == expected.end() && (apart || expected.empty())) expected.push_back(name);
    const auto scan = ScanParquet(f.session, files, {.union_by_name = true});
    Names found;
    for (const auto& field : scan.schema().fields) found.push_back(field.name);
    CHECK(found.front() == "k" && Names(found.begin() + 1, found.end()) == expected);
    for (const auto& name : expected) {
      const auto cell = [&](size_t file, const Names& own) {
        if (std::ranges::find(own, name) != own.end()) return std::to_string(value(file, name));
        return apart || own.empty() ? std::string("null") : std::to_string(value(file, own.front()));
      };
      f.session.RegisterQuery("t", scan.Select({Col("k"), Col(name).Cast(Type::Int64).Alias("v")}));
      CHECK(f.Ask("SELECT v FROM t ORDER BY k") == (Names{cell(0, first), cell(1, second)}));
    }
  }
}

// A file notes the unit of a length of time beside a number of 64 bits. The numbers of one unit are not those of another one.
void LengthsKeepTheirUnit() {
  Fixture f;
  const std::pair<TimeUnit, const char*> units[]{{TimeUnit::Second, "0"}, {TimeUnit::Milli, "3"}, {TimeUnit::Micro, "6"}, {TimeUnit::Nano, "9"}};
  const auto columns = [](const Type& type) {
    return std::vector<ParquetColumn>{{.name = "l", .type = type}, {.name = "list", .type = Type::List(Field{"item", type})}, {.name = "st", .type = Type::Struct({{"a", type}})}};
  };
  const std::string nested = " AS l, [v] AS list, {'a': v} AS st FROM (SELECT ";
  const auto plain = f.Write("SELECT v" + nested + "3::BIGINT AS v)");
  for (const auto& [of_file, digits] : units) {
    const auto file = f.Write("SELECT v" + nested + "CAST('3 seconds' AS INTERVAL(" + digits + ")) AS v)");
    const auto in_file = Type::Duration(of_file).ToString();
    for (const auto& [asked, ignored] : units) {
      const auto type = Type::Duration(asked);
      if (asked == of_file) {
        f.session.RegisterQuery("t", ScanParquet(f.session, {{.path = file}}, {.columns = columns(type)}));
        CHECK(f.Ask("SELECT count(*) FROM t WHERE epoch(l) = 3 AND epoch(list[1]) = 3 AND epoch(st.a) = 3") == std::vector<std::string>{"1"});
      } else {
        for (const auto& column : columns(type)) {
          const auto message = FailsWith(f, {{.path = file}}, {column});
          CHECK(Has(message, "of the table is " + type.ToString() + ", and the field '" + column.name) && Has(message, "is " + in_file) && Has(message, file));
        }
      }
      // A file that notes nothing has the unit of the table.
      f.session.RegisterQuery("p", ScanParquet(f.session, {{.path = plain}}, {.columns = columns(type)}));
      CHECK(f.Ask("SELECT count(*) FROM p WHERE l = list[1] AND l = st.a AND epoch(l) = 3") == std::vector<std::string>{asked == TimeUnit::Second ? "1" : "0"});
    }
    // As a number, it is what the file holds.
    f.session.RegisterQuery("n", ScanParquet(f.session, {{.path = file}}, {.columns = columns(Type::Int64)}));
    CHECK(f.Ask("SELECT l FROM n WHERE l = list[1] AND l = st.a") == std::vector<std::string>{"3" + std::string(static_cast<size_t>(digits[0] - '0'), '0')});
  }
}

// Rows of `sql`, whose column 1 is a list of pairs, with a map in its place.
Query WithMap(Session& session, const std::string& sql) {
  Schema schema;
  std::vector<Batch> batches;
  const auto table = session.Sql(sql).Collect();
  for (const auto& batch : table.batches()) {
    ArrowSchema types{};
    ArrowArray rows{};
    ExportArray(batch, &types, &rows);
    auto& map = *types.children[1];
    auto& pair = *map.children[0];
    CHECK(std::string(map.format) == "+l");
    const_cast<char*>(map.format)[1] = 'm';  // The release frees this text.
    pair.flags &= ~ARROW_FLAG_NULLABLE;
    pair.children[0]->flags &= ~ARROW_FLAG_NULLABLE;
    batches.push_back(ImportArray(&types, &rows));
    schema = batches.back().schema();
  }
  return session.FromTable(Table::FromBatches(schema, std::move(batches)));
}

void MapsHaveIdsForKeysAndValues() {
  Fixture f;
  // The keys go down in each map.
  f.session.RegisterQuery("maps", WithMap(f.session, "SELECT id, list(struct_pack(key := k, value := k * 3) ORDER BY k DESC) AS m FROM"
      " (SELECT range AS id, range AS k FROM range(0, 1500) UNION ALL SELECT range, range + 1 FROM range(0, 1500)) GROUP BY id ORDER BY id"));
  const std::string sql = "SELECT id, m, struct_pack(n := m, x := id) AS st FROM maps ORDER BY id";
  const auto path = f.Write(sql);
  const auto types = ScanParquet(f.session, path).schema();
  const auto map = Type::Map(Type::Int64, Type::Int64);
  const auto columns = [&](std::vector<int32_t> m, std::vector<int32_t> st) {
    return std::vector<ParquetColumn>{{.name = "pairs", .type = types.fields[1].type, .field_ids = std::move(m)},
                                      {.name = "both", .type = types.fields[2].type, .field_ids = std::move(st)}};
  };
  const Ids ids{{"m", 2}, {"m.key_value.key", 3}, {"m.key_value.value", 4},
                {"st", 5}, {"st.n", 6}, {"st.n.key_value.key", 7}, {"st.n.key_value.value", 8}, {"st.x", 9}};
  const auto file = InMemory(f.File(sql, ids));
  CHECK(types.fields[1].type == map);
  f.session.RegisterQuery("want", ScanParquet(f.session, path));
  f.session.RegisterQuery("t", ScanParquet(f.session, {file}, {.columns = columns({2, 3, 4}, {5, 6, 7, 8, 9})}));
  const auto want = f.Ask("SELECT st.x, map_keys(m)[1], map_values(m)[2], map_values(st.n)[1] FROM want");
  CHECK(want.size() == 1500 && want[8] == "8|9|24|27");
  CHECK(f.Ask("SELECT both.x, map_keys(pairs)[1], map_values(pairs)[2], map_values(both.n)[1] FROM t") == want);
  // Older files can have narrower keys and values.
  f.session.RegisterQuery("narrow", WithMap(f.session, "SELECT range AS id, list(struct_pack(key := CAST(-range AS INTEGER),"
      " value := CAST(range AS REAL))) AS m FROM range(0, 1500) GROUP BY range ORDER BY range"));
  f.session.RegisterQuery("t", ScanParquet(f.session, {{.path = f.Write("SELECT m FROM narrow")}},
                                           {.columns = {{.name = "m", .type = Type::Map(Type::Int64, Type::Float64)}}}));
  CHECK(f.Ask("SELECT sum(map_keys(m)[1]), sum(map_values(m)[1]) FROM t") == std::vector<std::string>{"-1124250|1124250.000000"});
  CHECK(Has(FailsWith(f, {file}, columns({2, 3, 40}, {5, 6, 7, 8, 9})), "'pairs.value' of the table has the field ID 40"));
  CHECK(Has(FailsWith(f, {file}, columns({2, 3, 4}, {5, 6, 70, 8, 9})), "'both.n.key' of the table has the field ID 70"));
  CHECK(Has(FailsWith(f, {file}, columns({2, 3, 4, 5}, {6, 7, 8, 9, 10})), "3 field IDs"));
  // Nobody looks whether the keys are in order, so no result may say so. This does not depend on the files.
  const auto sorted = Type::Map(Type::Int64, Type::Int64, true);
  for (const auto& type : {sorted, Type::Struct({{"l", Type::List(sorted)}})})
    for (const auto& files : {std::vector<ParquetFile>{}, {{.path = path}}})
      CHECK(Has(FailsWith(f, files, {{.name = "m", .type = type}}), "sorted"));
}

std::shared_ptr<const ParquetFieldIds> ByName(std::map<std::vector<std::string>, int32_t> names, bool always = false) {
  return std::make_shared<const ParquetFieldIds>(ParquetFieldIds{std::move(names), always});
}

// Files that came into the table from somewhere else have no IDs, and the catalog knows what their names mean.
void ANameCanStandForAnId() {
  Fixture f;
  using Lines = std::vector<std::string>;
  const ParquetColumn price{.name = "price", .type = Type::Int64, .field_ids = {1}, .missing = Value::Int64(-1)},
      cost{.name = "cost", .type = Type::Int64, .field_ids = {2}};
  const std::string sql = "SELECT CAST(11 AS BIGINT) AS price, CAST(99 AS BIGINT) AS cost FROM range(0, 2)";
  const auto none = InMemory(f.File(sql, {}), "no IDs");
  const auto with = [](ParquetFile file, std::shared_ptr<const ParquetFieldIds> ids, std::map<std::string, Value> values = {}) {
    file.field_ids = std::move(ids);
    file.values = std::move(values);
    return file;
  };
  const auto rows = [&](std::vector<ParquetFile> files, const std::string& query) {
    f.session.RegisterQuery("t", ScanParquet(f.session, std::move(files), {.columns = {price, cost}}));
    return f.Ask(query);
  };
  // The same bytes, whose names mean other columns. The files lie side by side, and so do their footers.
  const auto a = ByName({{{"price"}, 1}, {{"cost"}, 2}}), b = ByName({{{"price"}, 2}, {{"cost"}, 1}});
  CHECK(rows({with(none, a), with(none, a), with(none, b), with(none, a)}, "SELECT price, cost FROM t") ==
        (Lines{"11|99", "11|99", "11|99", "11|99", "99|11", "99|11", "11|99", "11|99"}));
  CHECK(f.Ask("SELECT count(*), sum(cost) FROM t WHERE price = 99") == Lines{"2|22"});
  // A name that means nothing here is no column. An ID without a field, and a second name that the file does not use, are fine.
  CHECK(rows({with(none, ByName({{{"cost"}, 2}, {{"kosten"}, 2}, {{"other"}, 7}}))}, "SELECT * FROM t") == (Lines{"-1|99", "-1|99"}));
  CHECK(Has(FailsWith(f, {with(none, ByName({{{"price"}, 1}}))}, {price, cost}), "'cost'"));
  CHECK(Has(FailsWith(f, {with(none, ByName({{{"price"}, 2}, {{"cost"}, 2}}))}, {price, cost}), "field ID 2"));
  // The value of a partition comes before the name, also a NULL. The other file has none.
  CHECK(rows({with(none, a, {{"price", Value::Int64(5)}}), with(none, a), with(none, a, {{"price", Value::Null(Type::Int64)}})}, "SELECT price, cost FROM t") ==
        (Lines{"5|99", "5|99", "11|99", "11|99", "null|99", "null|99"}));
  CHECK(f.Ask("SELECT count(*), count(price), min(price), max(price) FROM t") == Lines{"6|4|5|11"});
  // The IDs of a file come before the names, unless the catalog says that they are not those of the table.
  const auto swapped = InMemory(f.File(sql, {{"price", 2}, {"cost", 1}}));
  CHECK(rows({with(swapped, a)}, "SELECT * FROM t") == (Lines{"99|11", "99|11"}));
  CHECK(rows({with(swapped, ByName(a->by_name, true)), with(none, ByName(a->by_name, true))}, "SELECT * FROM t") == Lines(4, "11|99"));
  CHECK(rows({with(swapped, ByName(a->by_name, true), {{"price", Value::Int64(5)}})}, "SELECT * FROM t") == Lines(2, "5|99"));
  CHECK(Has(FailsWith(f, {with(InMemory(f.File(sql, {{"price", 1}})), a)}, {price, cost}), "some have none"));
  // For a file with IDs, the field comes before the value.
  CHECK(rows({with(swapped, a, {{"price", Value::Int64(5)}})}, "SELECT * FROM t") == (Lines{"99|11", "99|11"}));
  // Without IDs in the table, nobody needs them for a file.
  CHECK(Has(FailsWith(f, {with(none, a)}, {{.name = "price", .type = Type::Int64}}), "ParquetColumn::field_ids"));
}

void NamesReachInsideAColumn() {
  Fixture f;
  f.session.RegisterQuery("maps", WithMap(f.session, "SELECT id, list(struct_pack(key := k, value := k * 3) ORDER BY k) AS m FROM"
      " (SELECT range AS id, range AS k FROM range(0, 1500)) GROUP BY id ORDER BY id"));
  // One name with a dot, and a struct with a field called `key`.
  const std::string sql = "SELECT id AS \"st.key\", struct_pack(key := id * 2, l := l) AS st, m FROM maps JOIN"
      " (SELECT range AS i, list(range * 5) AS l FROM range(0, 1500) GROUP BY range) ON id = i ORDER BY id";
  const auto types = ScanParquet(f.session, f.Write(sql)).schema();
  const std::map<std::vector<std::string>, int32_t> names{{{"st.key"}, 1}, {{"st"}, 2}, {{"st", "key"}, 3}, {{"st", "l"}, 4},
      {{"st", "l", "element"}, 5}, {{"m"}, 6}, {{"m", "key"}, 7}, {{"m", "value"}, 8}};
  const auto scan = [&](std::map<std::vector<std::string>, int32_t> by_name) {
    auto file = InMemory(f.File(sql, {}));
    file.field_ids = ByName(std::move(by_name));
    return std::pair(std::vector<ParquetFile>{file}, std::vector<ParquetColumn>{{.name = "id", .type = Type::Int64, .field_ids = {1}},
        {.name = "both", .type = types.fields[1].type, .field_ids = {2, 3, 4, 5}}, {.name = "pairs", .type = types.fields[2].type, .field_ids = {6, 7, 8}}});
  };
  const auto [files, columns] = scan(names);
  f.session.RegisterQuery("t", ScanParquet(f.session, files, {.columns = columns}));
  CHECK(f.Ask("SELECT sum(id), sum(both.key), sum(both.l[1]), sum(map_keys(pairs)[1]), sum(map_values(pairs)[1]) FROM t") ==
        std::vector<std::string>{"1124250|2248500|5621250|1124250|3372750"});
  // The file can have IDs of its own everywhere, which mean other columns.
  auto [other, wanted] = scan(names);
  other[0] = InMemory(f.File(sql, {{"st.l", 8}, {"st", 7}, {"m", 1}, {"m.key_value", 2}, {"m.key_value.key", 3}}));
  other[0].field_ids = ByName(names, true);
  f.session.RegisterQuery("t", ScanParquet(f.session, other, {.columns = wanted}));
  CHECK(f.Ask("SELECT sum(id), sum(both.l[1]), sum(map_values(pairs)[1]) FROM t") == std::vector<std::string>{"1124250|5621250|3372750"});
  // Those of the groups inside a list and a map mean nothing, also beside a column that has nothing to do with them.
  for (const std::string group : {"st.l.list", "m.key_value"}) {
    other[0] = InMemory(f.File(sql, {{group, 1}}));
    other[0].field_ids = ByName(names, true);
    CHECK(ScanParquet(f.session, other, {.columns = {wanted[0]}}).Collect().num_rows() == 1500);
  }
  for (const auto& [path, shown] : std::vector<std::pair<std::vector<std::string>, std::string>>{
           {{"st", "key"}, "'both.key'"}, {{"st", "l", "element"}, "'both.l."}, {{"m", "value"}, "'pairs.value'"}}) {
    auto fewer = names;
    fewer.erase(path);
    auto [incomplete, same] = scan(std::move(fewer));
    const auto message = FailsWith(f, incomplete, same);
    CHECK(Has(message, shown) && Has(message, "has none"));
  }
}

// Old writers have lists without a group around them: one repeated field, which is the list and its item in one.
void ARepeatedFieldHasTwoNames() {
  Fixture f;
  // Neither a list nor an item can be missing here, as in such a file.
  Schema schema;
  std::vector<Batch> batches;
  const auto table = f.session.Sql("SELECT list(v ORDER BY v) AS l FROM (SELECT range AS id, range AS v FROM range(0, 1000) UNION ALL"
                                   " SELECT range, range * 2 FROM range(0, 1000)) GROUP BY id ORDER BY id").Collect();
  for (const auto& batch : table.batches()) {
    ArrowSchema types{};
    ArrowArray rows{};
    ExportArray(batch, &types, &rows);
    types.children[0]->flags &= ~ARROW_FLAG_NULLABLE;
    types.children[0]->children[0]->flags &= ~ARROW_FLAG_NULLABLE;
    batches.push_back(ImportArray(&types, &rows));
    schema = batches.back().schema();
  }
  f.session.RegisterQuery("lists", f.session.FromTable(Table::FromBatches(schema, std::move(batches))));
  auto file = InMemory(WithFooter(*Load(f.Write("SELECT l FROM lists")), [](auto& footer) {
    // `required group l (LIST) { repeated group list { required int64 element } }` has the levels of `repeated int64 l`.
    CHECK(footer.schema.size() == 4 && footer.schema[1].name == "l" && footer.schema[3].name == "element");
    CHECK(footer.schema[1].repetition_type == 0 && footer.schema[3].repetition_type == 0);
    auto field = footer.schema[3];
    field.name = "l";
    field.__set_repetition_type(footer.schema[2].repetition_type);
    footer.schema.resize(1);
    footer.schema.push_back(field);
    for (auto& group : footer.row_groups) group.columns[0].meta_data.path_in_schema = {"l"};
  }));
  const auto type = ScanParquet(f.session, {file}).schema().fields[0].type;
  CHECK(type == Type::List(Field{"l", Type::Int64, false}));
  std::vector<ParquetColumn> columns{{.name = "tags", .field_ids = {5, 6}}};
  file.field_ids = ByName({{{"l"}, 5}, {{"l", "element"}, 6}});
  for (const auto& wanted : {Type::LargeList(Field{"item", Type::Int64, false}), Type::List(Field{"item", Type::Int64, false})}) {
    columns[0].type = wanted;
    const auto scan = ScanParquet(f.session, {file}, {.columns = columns});
    CHECK(scan.schema().fields[0].type == wanted);
    f.session.RegisterQuery("t", scan);
    CHECK(f.Ask("SELECT sum(tags[1]), sum(tags[2]), count(*) FROM t") == std::vector<std::string>{"499500|999000|1000"});
  }
  // The item has an ID like any field inside another one, also if the table does not ask for the list.
  const ParquetColumn price{.name = "price", .type = Type::Int64, .field_ids = {6}, .missing = Value::Int64(-1)};
  CHECK(Has(FailsWith(f, {file}, {price}), "inside another one"));
  file.field_ids = ByName({{{"l"}, 5}, {{"l", "element"}, 5}});
  CHECK(Has(FailsWith(f, {file}, {price}), "two fields have the field ID 5"));
  file.field_ids = ByName({{{"l"}, 5}});
  CHECK(Has(FailsWith(f, {file}, columns), "'tags.item' of the table has the field ID 6, and the field 'l.l' has none"));
}

void ColumnsCanBeFoundByName() {
  Fixture f;
  const auto one = f.Write("SELECT range AS id, 'a' || CAST(range AS VARCHAR) AS s, 1 AS more FROM range(0, 10)");
  const auto two = f.Write("SELECT 'b' || CAST(range AS VARCHAR) AS s, range AS id FROM range(10, 20)");
  // The offsets of a text are as wide as the table says, whatever the program that wrote the file used.
  for (const auto& text : {Type::Utf8, Type::LargeUtf8()}) {
    const auto scan = ScanParquet(f.session, {{.path = one}, {.path = two}},
                                  {.columns = {{.name = "s", .type = text}, {.name = "id", .type = Type::Int64}}});
    CHECK(scan.schema().fields[0].type == text);
    f.session.RegisterQuery("t", scan);
    CHECK(f.Ask("SELECT min(s), max(s), sum(id), count(*) FROM t") == std::vector<std::string>{"a0|b19|190|20"});
    CHECK(f.Ask("SELECT s, id FROM t WHERE s = 'b12'") == std::vector<std::string>{"b12|12"});
  }
  const auto message = FailsWith(f, {{.path = one}, {.path = two}}, {{.name = "more", .type = Type::Int64}});
  CHECK(Has(message, "'more'") && Has(message, two));
}

void ANullMakesAColumnNullable() {
  Fixture f;
  const std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64, .nullable = false}};
  const auto never = f.Write("SELECT range AS id FROM range(0, 10)");
  const auto perhaps = f.Write("SELECT CASE WHEN range = 3 THEN NULL ELSE range END AS id FROM range(0, 10)");
  CHECK(!ScanParquet(f.session, {{.path = never}}, {.columns = columns}).schema().fields[0].nullable);
  // The null is in a row that no query sees. The footer cannot tell.
  const auto both = ScanParquet(f.session, {{.path = never}, {.path = perhaps, .hidden = {{3, 4}}}}, {.columns = columns});
  CHECK(both.schema().fields[0].nullable);
  f.session.RegisterQuery("t", both);
  CHECK(f.Ask("SELECT count(*), count(id), sum(id) FROM t") == std::vector<std::string>{"19|19|87"});
}

void ATableCanHaveNoFiles() {
  Fixture f;
  const std::vector<ParquetColumn> columns{{.name = "id", .type = Type::Int64, .nullable = false, .field_ids = {1}},
                                           {.name = "s", .type = Type::Utf8, .field_ids = {2}}};
  const auto scan = ScanParquet(f.session, {}, {.columns = columns});
  CHECK((scan.schema() == Schema{{{"id", Type::Int64, false}, {"s", Type::Utf8, true}}, {}}));
  f.session.RegisterQuery("t", scan);
  CHECK(f.Ask("SELECT count(*), max(s) FROM t") == std::vector<std::string>{"0|null"});
  CHECK(f.Ask("SELECT x, s FROM (SELECT 1 AS x) LEFT JOIN t ON x = id") == std::vector<std::string>{"1|null"});
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(f.session, std::vector<ParquetFile>{}, ParquetScanOptions{}); });
}

void ColumnsMustAgreeWithEachOther() {
  Fixture f;
  const auto column = [](std::string name, std::vector<int32_t> ids) {
    return ParquetColumn{.name = std::move(name), .type = Type::Int64, .field_ids = std::move(ids)};
  };
  CHECK(Has(FailsWith(f, {}, {column("a", {1}), column("a", {2})}), "'a'"));
  CHECK(Has(FailsWith(f, {}, {column("a", {1}), column("b", {1})}), "field ID 1"));
  CHECK(Has(FailsWith(f, {}, {column("a", {1}), column("b", {})}), "or none"));
  CHECK(Has(FailsWith(f, {}, {column("a", {}), column("b", {1})}), "or none"));
  CHECK(Has(FailsWith(f, {}, {column("a", {1, 2})}), "1 field IDs"));
  CHECK(Has(FailsWith(f, {}, {column("a", {-1})}), "negative"));
  for (const auto& name : {std::string(), std::string("a\0b", 3)}) CHECK(Has(FailsWith(f, {}, {column(name, {})}), "name"));
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"names", ColumnsKeepTheirIdUnderAnotherName},
      {"only IDs", OnlyTheIdsDecide},
      {"doubts", ADoubtIsAnError},
      {"nested", FieldsInsideAColumnHaveIdsToo},
      {"letters", NamesInOtherLetters},
      {"lengths", LengthsKeepTheirUnit},
      {"maps", MapsHaveIdsForKeysAndValues},
      {"names for IDs", ANameCanStandForAnId},
      {"names inside", NamesReachInsideAColumn},
      {"repeated field", ARepeatedFieldHasTwoNames},
      {"by name", ColumnsCanBeFoundByName},
      {"nullable", ANullMakesAColumnNullable},
      {"no files", ATableCanHaveNoFiles},
      {"columns", ColumnsMustAgreeWithEachOther},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
