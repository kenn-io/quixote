// SPDX-License-Identifier: MIT
// Lists, maps and structs in Parquet, where levels say which items belong together. Pages can end in the middle of a list, hold no item
// at all, or have levels that say something wrong. The files are built here, value by value.
#include <functional>

#include "parquet/nested_reader.h"
#include "parquet_kinds.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
// A value of any type: NULL, the bytes of a number or a text, or the parts of a list or a struct.
struct Value {
  bool null = true;
  std::string bytes = {};
  std::vector<Value> parts = {};
};
Value Leaf(std::string bytes) { return {false, std::move(bytes)}; }
Value Number(int64_t value) { return Leaf(std::string(reinterpret_cast<const char*>(&value), 8)); }
Value Of(std::vector<Value> parts) { return {false, {}, std::move(parts)}; }

// What is in a row of a leaf, or that nothing is there. The levels are those of the format.
struct Event {
  uint64_t repetition, definition;
  std::string value = {};
};
using Events = std::vector<Event>;
struct LeafPath {
  std::vector<size_t> children;
  std::vector<std::string> names;  // In the file.
  Type type;
  uint64_t definition, repetition;
};
void FindLeaves(const Field& field, std::vector<LeafPath>& out, const LeafPath& above) {
  auto here = above;
  here.type = field.type;
  here.definition += field.nullable;
  if (!field.type.is_nested()) return out.push_back(here);
  const bool list = field.type.has_list_offsets();
  here.definition += list, here.repetition += list;
  // The entries of a map are a repeated group with a key and a value.
  const bool map = field.type.id() == TypeId::kMap;
  if (list) here.names.push_back(map ? "key_value" : "list");
  for (size_t i = 0; i < field.type.fields().size(); ++i) {
    auto child = here;
    child.children.push_back(i);
    if (!map) child.names.push_back(list ? "element" : field.type.fields()[i].name);
    FindLeaves(field.type.fields()[i], out, child);
  }
}
std::vector<LeafPath> LeavesOf(const Field& field) {
  std::vector<LeafPath> out;
  FindLeaves(field, out, {{}, {field.name}, field.type, 0, 0});
  return out;
}
void Shred(const Field& field, const Value& value, std::span<const size_t> path, Events& out, uint64_t repetition = 0, uint64_t definition = 0, uint64_t depth = 0) {
  CHECK(field.nullable || !value.null);
  if (value.null) return out.push_back({repetition, definition});
  definition += field.nullable;
  if (!field.type.is_nested()) return out.push_back({repetition, definition, value.bytes});
  const auto& child = field.type.fields()[path[0]];
  if (!field.type.has_list_offsets()) return Shred(child, value.parts[path[0]], path.subspan(1), out, repetition, definition, depth);
  if (value.parts.empty()) return out.push_back({repetition, definition});
  for (size_t i = 0; i < value.parts.size(); ++i) Shred(child, value.parts[i], path.subspan(1), out, i ? depth + 1 : repetition, definition + 1, depth + 1);
}

// A field with the name of a kind is stored like it. Other fields are integers, decimals, texts and BOOLEAN.
const Kind* StoredAs(const std::string& name) {
  const auto kind = std::ranges::find(Kinds(), name, &Kind::name);
  return kind == Kinds().end() ? nullptr : &*kind;
}
format::Type::type PhysicalOf(const Type& type, const std::string& name = "") {
  if (const auto* kind = StoredAs(name)) return kind->type.type;
  return type == Type::Boolean ? format::Type::BOOLEAN : type == Type::Utf8 ? format::Type::BYTE_ARRAY : format::Type::INT64;
}
void Describe(const Field& field, const std::string& name, std::vector<format::SchemaElement>& out) {
  if (const auto* kind = StoredAs(name)) {
    out.push_back(kind->type);
    out.back().__set_repetition_type(field.nullable ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
    return;
  }
  auto element = PageType(name, PhysicalOf(field.type), field.nullable);
  const bool list = field.type.has_list_offsets(), map = field.type.id() == TypeId::kMap;
  if (field.type.is_nested()) {
    element.__isset.type = false;
    element.__set_num_children(static_cast<int32_t>(list ? 1 : field.type.fields().size()));
    if (list) element.__set_converted_type(map ? format::ConvertedType::MAP : format::ConvertedType::LIST);
  } else if (field.type == Type::Utf8) {
    element.__set_converted_type(format::ConvertedType::UTF8);
  } else if (field.type.id() == TypeId::Decimal128) {
    element.__set_converted_type(format::ConvertedType::DECIMAL);
    element.__set_precision(field.type.precision());
    element.__set_scale(field.type.scale());
  }
  out.push_back(element);
  if (list) {
    format::SchemaElement repeated;
    repeated.__set_name(map ? "key_value" : "list");
    repeated.__set_repetition_type(format::FieldRepetitionType::REPEATED);
    repeated.__set_num_children(map ? 2 : 1);
    out.push_back(repeated);
    if (!map) return Describe(field.type.fields()[0], "element", out);
  }
  if (field.type.is_nested())
    for (const auto& child : (map ? field.type.fields()[0].type : field.type).fields()) Describe(child, child.name, out);
}

// The pages of one leaf, one behind the other, and how many values and missing ones they have together.
struct Chunk {
  std::string bytes;
  size_t count = 0;
  void Add(const std::string& page, size_t values = 0) { bytes += page, count += values; }
};
// A file with one column and one row group.
std::shared_ptr<const Bytes> FileOf(const Field& field, size_t rows, const std::vector<Chunk>& chunks, Codec codec = Codec::UNCOMPRESSED) {
  format::SchemaElement root;
  root.__set_name("schema");
  root.__set_num_children(1);
  std::vector schema{root};
  Describe(field, field.name, schema);
  std::string file = "PAR1";
  format::RowGroup group;
  group.__set_num_rows(static_cast<int64_t>(rows));
  const auto leaves = LeavesOf(field);
  CHECK(leaves.size() == chunks.size());
  for (size_t i = 0; i < leaves.size(); ++i) {
    format::ColumnMetaData meta;
    meta.__set_type(PhysicalOf(leaves[i].type, leaves[i].names.back()));
    meta.__set_path_in_schema(leaves[i].names);
    meta.__set_codec(codec);
    meta.__set_num_values(static_cast<int64_t>(chunks[i].count));
    meta.__set_total_uncompressed_size(static_cast<int64_t>(chunks[i].bytes.size()));
    meta.__set_total_compressed_size(static_cast<int64_t>(chunks[i].bytes.size()));
    meta.__set_data_page_offset(static_cast<int64_t>(file.size()));
    file += chunks[i].bytes;
    format::ColumnChunk chunk;
    chunk.__set_file_offset(0);
    chunk.__set_meta_data(meta);
    group.columns.push_back(chunk);
  }
  return Finish(std::move(file), std::move(schema), leaves.size(), {group});
}

format::Encoding::type EncodingOf(Coding coding) {
  switch (coding) {
    case Coding::Deltas: return format::Encoding::DELTA_BINARY_PACKED;
    case Coding::DeltaLength: return format::Encoding::DELTA_LENGTH_BYTE_ARRAY;
    case Coding::DeltaBytes: return format::Encoding::DELTA_BYTE_ARRAY;
    case Coding::Split: return format::Encoding::BYTE_STREAM_SPLIT;
    case Coding::Runs: return format::Encoding::RLE;
    case Coding::Dictionary: return format::Encoding::RLE_DICTIONARY;
    default: return format::Encoding::PLAIN;
  }
}
std::vector<Coding> CodingsOf(const Type& type, const std::string& name = "") {
  if (const auto* kind = StoredAs(name)) {
    std::vector<Coding> out;
    for (const auto coding : {Coding::Plain, Coding::Deltas, Coding::Split, Coding::DeltaBytes, Coding::DeltaLength})
      if (CodingFor(kind->type, coding) == coding) out.push_back(coding);
    return out;
  }
  if (type == Type::Boolean) return {Coding::Plain, Coding::Runs};
  if (type == Type::Utf8) return {Coding::Plain, Coding::DeltaLength, Coding::DeltaBytes};
  return {Coding::Plain, Coding::Deltas, Coding::Split};
}
enum class LevelCoding { Runs, Packed, Old };  // The old one is packed from the highest bit on, and only in version 1.
std::optional<std::string> EncodeLevels(const std::vector<uint64_t>& levels, uint64_t most, LevelCoding coding) {
  if (!most) return {};
  const auto width = static_cast<unsigned>(std::bit_width(most));
  if (coding != LevelCoding::Old) return coding == LevelCoding::Runs || levels.empty() ? pages::Hybrid(levels, width) : pages::Packed(levels, width);
  std::string out((levels.size() * width + 7) / 8, '\0');
  for (size_t bit = 0; bit < levels.size() * width; ++bit)
    if (levels[bit / width] >> (width - 1 - bit % width) & 1) out[bit / 8] |= static_cast<char>(128 >> bit % 8);
  return out;
}
PageParts PageOf(const Events& events, const LeafPath& leaf, Coding coding = Coding::Plain, LevelCoding levels = LevelCoding::Runs) {
  PageParts page;
  std::vector<uint64_t> repetitions, definitions;
  std::vector<std::string> values;
  for (const auto& event : events) {
    repetitions.push_back(event.repetition), definitions.push_back(event.definition);
    page.rows += event.repetition == 0;
    if (event.definition == leaf.definition) values.push_back(event.value);
    else ++page.nulls;
  }
  page.count = static_cast<int32_t>(events.size());
  page.repetition = EncodeLevels(repetitions, leaf.repetition, levels);
  page.definition = EncodeLevels(definitions, leaf.definition, levels);
  page.packed_levels = levels == LevelCoding::Old;
  page.encoding = EncodingOf(coding);
  page.values = pages::Encode(values, coding, PhysicalOf(leaf.type, leaf.names.back()));
  return page;
}

// The rows of a result and those that a file has, as texts that say which list or struct a value is in.
std::string Show(const Field& field, const Value& value, bool stored) {
  if (value.null) return "null";
  const auto& type = field.type;
  if (const auto* kind = StoredAs(field.name)) return "x" + Hex(stored ? kind->result(value.bytes) : value.bytes);
  if (type.has_byte_offsets()) return "'" + value.bytes + "'";
  if (!type.is_nested()) return type == Type::Boolean ? (value.bytes[0] ? "true" : "false") : std::to_string(pages::As<int64_t>(value.bytes.substr(0, 8)));  // Also a small decimal.
  const bool list = type.has_list_offsets();
  std::string out;
  for (size_t i = 0; i < value.parts.size(); ++i) out += (i ? ", " : "") + Show(type.fields()[list ? 0 : i], value.parts[i], stored);
  return (list ? "[" : "{") + out + (list ? "]" : "}");
}
Value At(const detail::Column& column, const Type& type, uint64_t row) {
  const auto at = column.offset + row;
  const auto bit = [&](const detail::Buffer& bits) { return std::to_integer<unsigned>(bits.data()[at / 8]) >> (at % 8) & 1; };
  if (column.validity.size() && !bit(column.validity)) return {};
  if (type.has_byte_offsets()) return Leaf(std::string(*detail::StringAt(column, row)));
  if (type == Type::Boolean) return Leaf(std::string(1, static_cast<char>(bit(column.values))));
  if (!type.is_nested()) return Leaf(std::string(reinterpret_cast<const char*>(column.values.data()) + detail::ValueBitWidth(type) / 8 * at, detail::ValueBitWidth(type) / 8));
  Value out = Of({});
  if (type.has_list_offsets()) {
    const auto* ends = reinterpret_cast<const int32_t*>(column.offsets.data()) + at;
    for (int32_t i = ends[0]; i < ends[1]; ++i) out.parts.push_back(At(column.children->columns[0], type.fields()[0].type, static_cast<uint64_t>(i)));
  } else {
    for (size_t i = 0; i < type.fields().size(); ++i) out.parts.push_back(At(column.children->columns[i], type.fields()[i].type, at));
  }
  return out;
}
// With `again`, our own writer makes a file of the rows first, with small pages and row groups, and that is read.
std::vector<std::string> Read(std::shared_ptr<const Bytes> file, const Field& field, bool again = false) {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  const Directory folder;
  if (again) {
    const auto path = folder.dir / "again.parquet";
    WriteParquet(ScanParquet(session, {InMemory(file)}), path.string(), {.row_group_rows = 40, .page_rows = 7});
    file = Load(path);
  }
  const auto table = ScanParquet(session, {InMemory(file)}).Collect();
  CHECK(table.schema().fields.size() == 1 && table.schema().fields[0].type == field.type && table.schema().fields[0].nullable == field.nullable);
  std::vector<std::string> out;
  for (const auto& batch : table.batches())
    for (uint64_t r = 0; r < batch.num_rows(); ++r) out.push_back(Show(field, At(detail::Columns(batch)[0], field.type, r), false));
  return out;
}
// The fields of a struct, those in the structs among them, and so on, each as a query gets it that asks for nothing else of the struct.
// Such a field is NULL where a struct around it is.
struct Inside {
  Field field;
  Expr expr;
  std::vector<Value> rows;
};
void FindInside(const Inside& outer, std::vector<Inside>& out) {
  if (outer.field.type.id() != TypeId::kStruct) return;
  for (size_t i = 0; i < outer.field.type.fields().size(); ++i) {
    const auto& child = outer.field.type.fields()[i];
    Inside inside{child, outer.expr.StructField(child.name), {}};
    for (const auto& row : outer.rows) inside.rows.push_back(row.null ? Value{} : row.parts[i]);
    out.push_back(inside);
    FindInside(inside, out);
  }
}
void CheckFields(const std::shared_ptr<const Bytes>& file, const std::vector<Inside>& all, const std::string& what) {
  if (all.empty()) return;
  const auto& rows = all[0].rows;
  std::vector<Expr> exprs;
  for (size_t i = 0; i < all.size(); ++i) exprs.push_back(all[i].expr.Alias(std::to_string(i)));
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  const auto table = ScanParquet(session, {InMemory(file)}).Select(exprs).Collect();
  size_t row = 0;
  for (const auto& batch : table.batches())
    for (uint64_t r = 0; r < batch.num_rows(); ++r, ++row)
      for (size_t i = 0; i < all.size(); ++i) {
        CHECK(table.schema().fields[i].type == all[i].field.type && row < rows.size());
        const auto got = Show(all[i].field, At(detail::Columns(batch)[i], all[i].field.type, r), false), expected = Show(all[i].field, all[i].rows[row], true);
        if (got == expected) continue;
        std::fprintf(stderr, "%s: field %zu (%s) of row %zu is %s and not %s\n", what.c_str(), i, all[i].field.name.c_str(), row, got.c_str(), expected.c_str());
        CHECK(false);
      }
  CHECK(row == rows.size());
}
void CheckFieldsAlone(const std::shared_ptr<const Bytes>& file, const Field& field, const std::vector<Value>& rows, const std::string& what) {
  std::vector<Inside> all, innermost;
  FindInside({field, Col(field.name), rows}, all);
  std::ranges::copy_if(all, std::back_inserter(innermost), [](const auto& inside) { return inside.field.type.id() != TypeId::kStruct; });
  CheckFields(file, innermost, what);
  CheckFields(file, all, what + ", with the structs around them");  // They are read once then, inside of the largest one.
}
// Reads `count` rows from `first` on. Those before them are passed by their levels, as far as they fill whole pages.
std::vector<std::string> ReadSome(const std::shared_ptr<const Bytes>& file, const Field& field, size_t first, size_t count) {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  const auto table = ScanParquet(session, {InMemory(file)}, {.columns = {{.name = field.name, .type = field.type, .nullable = field.nullable}}, .row_number_column = "row"})
                         .Filter(Col("row").GreaterEqual(Lit(static_cast<int64_t>(first))).And(Col("row").Less(Lit(static_cast<int64_t>(first + count)))))
                         .Select({Col(field.name)}).Collect();
  std::vector<std::string> out;
  for (const auto& batch : table.batches())
    for (uint64_t r = 0; r < batch.num_rows(); ++r) out.push_back(Show(field, At(detail::Columns(batch)[0], field.type, r), false));
  return out;
}
// A nested column comes in pieces. These have less than usual: a few bytes, or a few rows, or one.
struct SmallPieces {
  SmallPieces(int64_t bytes, int64_t rows, int64_t few_rows) { Set(bytes, rows, few_rows); }
  ~SmallPieces() {
    const detail::parquet_scan::PieceLimits usual;
    Set(usual.bytes, usual.rows, usual.few_rows);
  }
  static void Set(int64_t bytes, int64_t rows, int64_t few_rows) {
    auto& limits = detail::parquet_scan::NestedPieces();
    limits.bytes = bytes, limits.rows = rows, limits.few_rows = few_rows;
  }
};
// The sizes take turns from file to file.
void CheckPieces(const std::shared_ptr<const Bytes>& file, const Field& field, const std::vector<std::string>& rows, const std::string& what) {
  static size_t turn = 0;
  const auto [bytes, most, few] = std::array{std::tuple{1, 32768, 1}, std::tuple{1 << 20, 3, 1}, std::tuple{60, 32768, 5}}[turn++ % 3];
  const SmallPieces pieces(bytes, most, few);
  const auto check = [&](const std::vector<std::string>& got, size_t first, size_t count) {
    if (std::ranges::equal(got, std::span(rows).subspan(first, count))) return;
    std::fprintf(stderr, "%s: wrong rows from %zu on, %zu of them for %zu, in pieces of %d bytes and %d rows\n", what.c_str(), first, got.size(), count, bytes, most);
    CHECK(false);
  };
  check(Read(file, field), 0, rows.size());
  if (const auto first = turn * 7 % rows.size(); turn % 2) check(ReadSome(file, field, first, 1), first, 1);
  else check(ReadSome(file, field, first / 2, rows.size() - first), first / 2, rows.size() - first);
}
void CheckRead(const std::shared_ptr<const Bytes>& file, const Field& field, const std::vector<Value>& rows, const std::string& what) {
  CheckFieldsAlone(file, field, rows, what);
  std::vector<std::string> expected;
  for (const auto& row : rows) expected.push_back(Show(field, row, true));
  const auto got = Read(file, field);
  if (got == expected) {
    CHECK(Read(file, field, true) == expected);
    CheckPieces(file, field, expected, what);
    return;
  }
  const auto at = static_cast<size_t>(std::ranges::mismatch(got, expected).in1 - got.begin());
  std::fprintf(stderr, "%s: %zu rows, and %zu expected. Row %zu is %s and not %s\n", what.c_str(), got.size(), expected.size(), at, at < got.size() ? got[at].c_str() : "missing",
               at < expected.size() ? expected[at].c_str() : "nothing");
  CHECK(false);
}

Field ListOf(Type item) { return {"l", Type::List(Field{"element", std::move(item), true, {}}), true, {}}; }
Field PairOf(Type a, Type b, std::optional<Type> c = {}) {
  std::vector<Field> fields{{"a", std::move(a), true, {}}, {"b", std::move(b), true, {}}};
  if (c) fields.push_back({"c", *c, true, {}});
  return ListOf(Type::Struct(std::move(fields)));
}
const Field kIntegers = ListOf(Type::Int64), kDeep = ListOf(Type::List(Field{"element", Type::Utf8, true, {}}));

// --- Pages that end anywhere. ---

Value AnyValue(const Field& field, Random& random) {
  if (field.nullable && random() % 5 == 0) return {};
  if (const auto* kind = StoredAs(field.name)) return Leaf(kind->any(random));
  if (field.type == Type::Int64) return Number(static_cast<int64_t>(random() % 100));
  if (field.type == Type::Boolean) return Leaf(std::string(1, static_cast<char>(random() % 2)));
  if (field.type == Type::Utf8) {
    std::string text;
    for (auto count = random() % 4; count; --count) text += "é";
    return Leaf(text);
  }
  std::vector<Value> parts;
  if (field.type.has_list_offsets())
    for (auto count = random() % 300 ? std::array{0, 0, 1, 2, 9}[random() % 5] : 900; count; --count) parts.push_back(AnyValue(field.type.fields()[0], random));
  else
    for (const auto& child : field.type.fields()) parts.push_back(AnyValue(child, random));
  return Of(std::move(parts));
}
// What the header of a page of version 2 says. Before version 12, Arrow let such a page begin inside of a row, wrote the number of items for
// that of the rows, and no NULLs if it made no statistics. Without statistics, parquet-java 1.15 to 1.17 wrote -1 for the NULLs.
enum class Says { Right, Arrow11, Java };
void PagesThatEndAnywhere(const Field& field, bool version_2, bool old_levels, Says says = Says::Right) {
  for (unsigned seed = 0; seed < 25; ++seed) {
    Random random(seed);
    std::vector<Value> rows;
    for (auto count = std::array{1, 7, 90}[seed % 3]; count; --count) rows.push_back(AnyValue(field, random));
    const auto codec = std::array{Codec::UNCOMPRESSED, Codec::SNAPPY, Codec::ZSTD}[random() % 3];
    std::vector<Chunk> chunks;
    for (const auto& leaf : LeavesOf(field)) {
      Events events;
      for (const auto& row : rows) Shred(field, row, leaf.children, events);
      const auto codings = CodingsOf(leaf.type, leaf.names.back());
      auto& chunk = chunks.emplace_back();
      for (size_t start = 0, stop; start < events.size(); start = stop) {
        stop = std::min<size_t>(events.size(), start + std::array{0, 1, 2, 5, 40, 2000}[random() % 6]);
        while (version_2 && says != Says::Arrow11 && stop < events.size() && events[stop].repetition) ++stop;  // A page of version 2 starts with a row.
        const Events part(events.begin() + static_cast<std::ptrdiff_t>(start), events.begin() + static_cast<std::ptrdiff_t>(stop));
        const auto levels = old_levels ? LevelCoding::Old : random() % 2 ? LevelCoding::Runs : LevelCoding::Packed;
        auto page = PageOf(part, leaf, codings[random() % codings.size()], levels);
        if (says == Says::Arrow11) {
          page.rows = page.count;
          if (seed % 2) page.nulls = 0;
        } else if (says == Says::Java) {
          page.nulls = -1;
          page.omits_nothing = seed % 2;
        }
        chunk.Add(DataPage(page, version_2, codec), part.size());
      }
    }
    CheckRead(FileOf(field, rows.size(), chunks, codec), field, rows, "seed " + std::to_string(seed));
  }
}

// A required field has no null of its own under a NULL struct. What it holds there is always the same, because whoever takes the field
// alone hands it on: zero, an empty text or list, or a struct of these.
void RequiredFieldsOfAnAbsentStruct(bool in_list) {
  const Field item{"element", Type::Int64, true, {}};
  const std::vector<Field> inside{{"a", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}, {"n", Type::Decimal128(18, 2), false, {}}, {"b", Type::Boolean, false, {}},
                                  {"l", Type::List(item), false, {}}, {"s", Type::Struct({Field{"b", Type::Boolean, false, {}}}), false, {}}};
  const auto no = Leaf(std::string(1, '\0')), yes = Leaf("\x01");
  const auto zero = Of({Number(0), Leaf(""), Number(0), no, Of({}), Of({no})}), one = Of({Number(1), Leaf("x"), Number(25), yes, Of({Number(5), {}}), Of({yes})});
  auto field = in_list ? ListOf(Type::Struct(inside)) : Field{"v", Type::Struct(inside), true, {}};
  std::vector<Value> rows;
  for (size_t i = 0; i < 30; ++i) {
    const auto value = std::array{Value{}, one, zero}[i % 3];
    rows.push_back(!in_list ? value : i % 5 == 0 ? Value{} : i % 5 == 1 ? Of({}) : Of({value, zero}));
  }
  for (const size_t page_rows : {2, 1000}) {
    std::vector<Chunk> chunks;
    for (const auto& leaf : LeavesOf(field)) {
      auto& chunk = chunks.emplace_back();
      for (size_t start = 0; start < rows.size(); start += page_rows) {
        Events events;
        for (size_t i = start; i < std::min(rows.size(), start + page_rows); ++i) Shred(field, rows[i], leaf.children, events);
        chunk.Add(DataPage(PageOf(events, leaf), true, Codec::UNCOMPRESSED), events.size());
      }
    }
    const auto file = FileOf(field, rows.size(), chunks);
    CheckRead(file, field, rows, "required fields");
    Session session(MakeTestRuntime({.cpu_threads = 2}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(file)}));
    const std::string name = in_list ? "l[1]" : "v";
    size_t absent = 0;
    const auto table = ScanParquet(session, {InMemory(file)}).Collect();
    for (const auto& batch : table.batches()) {
      const auto& top = detail::Columns(batch)[0];
      const auto& structs = in_list ? top.children->columns[0] : top;
      const auto begin = in_list ? reinterpret_cast<const int32_t*>(top.offsets.data())[top.offset] : 0;
      const auto end = in_list ? reinterpret_cast<const int32_t*>(top.offsets.data())[top.offset + batch.num_rows()] : static_cast<int32_t>(batch.num_rows());
      for (auto i = static_cast<uint64_t>(begin); i < static_cast<uint64_t>(end); ++i) {
        const bool null = At(structs, Type::Struct(inside), i).null;
        absent += null;
        for (size_t f = 0; f < inside.size(); ++f) {
          const auto held = At(structs.children->columns[f], inside[f].type, structs.offset + i);
          CHECK(!held.null && (!null || Show(inside[f], held, false) == Show(inside[f], zero.parts[f], false)));
        }
      }
    }
    CHECK(absent == (in_list ? 6 : 10));
    // One field alone, and a filter for the value that is also under the nulls.
    size_t zeros = 0;
    for (const auto& row : rows) {
      const auto& value = !in_list ? row : row.parts.empty() ? Value{} : row.parts[0];
      zeros += !value.null && Show(inside[0], value.parts[0], true) == "0";
    }
    for (const std::string condition : {".a = 0", ".t = ''", ".n = 0", ".b = false", ".s.b = false", ".a < 1"})
      CHECK(Rows(session.Sql("SELECT count(*) AS n FROM t WHERE " + name + condition).Collect()) == std::vector{std::to_string(zeros)});
  }
}

// --- Pages without an element or without a value. ---

struct Item {
  const char* name;
  Type type;
  std::string values[2];
};
const Item kItems[] = {{"BIGINT", Type::Int64, {Number(7).bytes, Number(8).bytes}}, {"DECIMAL as an integer", Type::Decimal128(18, 2), {Number(7).bytes, Number(8).bytes}},
                       {"VARCHAR", Type::Utf8, {"seven", "eight"}}, {"BOOLEAN", Type::Boolean, {std::string(1, '\0'), "\x01"}}};
const Codec kCodecs[] = {Codec::UNCOMPRESSED, Codec::SNAPPY, Codec::ZSTD};

void PagesWithoutAnyElement(const Item& item) {
  const auto field = ListOf(item.type);
  const auto leaf = LeavesOf(field)[0];
  const std::vector<Value> empty{{}, Of({}), Of({})}, full{Of({Leaf(item.values[1])}), Of({{}, Leaf(item.values[1])})};
  const std::vector<std::vector<Value>> files[] = {{empty}, {empty, full}, {full, empty}, {empty, empty, full, empty, empty, full}, {empty, empty, empty}};
  for (const auto& parts : files) {
    for (const auto codec : kCodecs) {
      for (const bool version_2 : {false, true}) {
        Chunk chunk;
        std::vector<Value> rows;
        for (const auto& part : parts) {
          Events events;
          for (const auto& row : part) Shred(field, row, leaf.children, events), rows.push_back(row);
          chunk.Add(DataPage(PageOf(events, leaf), version_2, codec), events.size());
        }
        CheckRead(FileOf(field, rows.size(), {chunk}, codec), field, rows, item.name);
      }
    }
  }
}

void Refused(const std::shared_ptr<const Bytes>& file, const Field& field, const std::vector<std::string>& messages) {
  const auto message = Fails(ErrorCode::Invalid, [&] { Read(file, field); });
  if (std::ranges::any_of(messages, [&](const auto& part) { return message.find(part) != message.npos; })) return;
  std::fprintf(stderr, "The error is \"%s\" and not \"%s\"\n", message.c_str(), messages[0].c_str());
  CHECK(false);
}

void ValuesBehindAPageWithoutElements(const Item& item) {
  const auto field = ListOf(item.type);
  const auto leaf = LeavesOf(field)[0];
  const std::map<Coding, std::string> errors{{Coding::Deltas, "delta count disagrees"}, {Coding::Split, "BYTE_STREAM_SPLIT size disagrees"}, {Coding::DeltaLength, "count disagrees"},
                                             {Coding::DeltaBytes, "count disagrees"}, {Coding::Runs, "excess Parquet Boolean values"},
                                             {Coding::Plain, item.type == Type::Boolean ? "excess Parquet Boolean values" : "trailing PLAIN string data"}};
  for (const auto coding : CodingsOf(item.type)) {
    // Nobody looks behind PLAIN numbers, because their number is known.
    if (coding == Coding::Plain && PhysicalOf(item.type) == format::Type::INT64) continue;
    for (const bool version_2 : {false, true}) {
      const auto full = PageOf({{0, leaf.definition, item.values[1]}}, leaf, coding);
      auto empty = PageOf({{0, 0}, {0, 1}}, leaf);
      Chunk right, wrong;
      right.Add(DataPage(full, version_2), 1), wrong.Add(DataPage(full, version_2), 1);
      right.Add(DataPage(empty, version_2), 2);
      CheckRead(FileOf(field, 3, {right}), field, {Of({Leaf(item.values[1])}), {}, Of({})}, item.name);
      empty.encoding = full.encoding, empty.values = full.values;
      wrong.Add(DataPage(empty, version_2), 2);
      Refused(FileOf(field, 3, {wrong}), field, {errors.at(coding)});
    }
  }
}

// A page has nothing for its value, but the page before has more than it needs.
void NoReadingOnInThePageBefore(const Item& item, bool list) {
  // Without optional fields a page has no levels, so it can be empty.
  const std::vector<Field> only{{"a", item.type, false, {}}};
  const Field field = list ? ListOf(item.type) : Field{"v", Type::Struct(only), false, {}};
  const auto leaf = LeavesOf(field)[0];
  const auto physical = PhysicalOf(item.type);
  const std::vector<std::string> missing{"truncated Parquet", "delta read count", "PLAIN string count", "count disagrees", "SPLIT size disagrees"};
  for (const auto codec : kCodecs) {
    for (const bool version_2 : {false, true}) {
      auto page = PageOf({{0, leaf.definition, item.values[1]}}, leaf);
      auto before = page;
      Chunk start;
      if (item.type == Type::Boolean) {  // Eight packed values, of which the page needs one.
        before.encoding = format::Encoding::RLE;
        before.values = std::string("\2\0\0\0\x03\xff", 6);
      } else {  // The entry 1, 2048 times. The page needs one of them.
        start.Add(DictionaryPage(pages::Encode({item.values[0], item.values[1]}, Coding::Plain, physical), 2, codec));
        before.encoding = format::Encoding::RLE_DICTIONARY;
        before.values = "\x01\x80\x20\x01";
      }
      start.Add(DataPage(before, version_2, codec), 1);
      const auto then = [&](const PageParts& last) {
        auto chunk = start;
        chunk.Add(DataPage(last, version_2, codec), 1);
        return FileOf(field, 2, {chunk}, codec);
      };
      page.values = pages::Encode({item.values[0]}, Coding::Plain, physical);
      CheckRead(then(page), field, {Of({Leaf(item.values[1])}), Of({Leaf(item.values[0])})}, item.name);
      auto codings = CodingsOf(item.type);
      if (item.type != Type::Boolean) codings.push_back(Coding::Dictionary);
      for (const auto coding : codings) {
        auto nothing = page;
        nothing.encoding = EncodingOf(coding);
        nothing.values.clear();
        Refused(then(nothing), field, missing);
        // Or only its header says that there is nothing. For zstd that is enough to decode nothing.
        const auto levels = list ? page.repetition->size() + page.definition->size() : 0;
        if (codec != Codec::ZSTD || (!version_2 && levels)) continue;
        nothing.values = page.values;
        nothing.size = static_cast<int32_t>(levels);
        Refused(then(nothing), field, missing);
      }
    }
  }
}

// --- Levels that say something wrong. ---

// A file of rows whose pages have other levels than these rows, given for each leaf.
void Wrong(const Field& field, size_t rows, const std::vector<std::vector<Events>>& leaves, const std::string& error, std::vector<bool> versions = {false}) {
  for (const bool version_2 : versions) {
    std::vector<Chunk> chunks;
    for (size_t i = 0; i < leaves.size(); ++i) {
      auto& chunk = chunks.emplace_back();
      for (const auto& events : leaves[i]) chunk.Add(DataPage(PageOf(events, LeavesOf(field)[i]), version_2), events.size());
    }
    Refused(FileOf(field, rows, chunks), field, {error});
  }
}
Event Item1(uint64_t repetition, uint64_t definition, int64_t value) { return {repetition, definition, Number(value).bytes}; }

void WrongLevels() {
  // The first row starts in its middle.
  Wrong(kIntegers, 3, {{{Item1(1, 3, 1), Item1(1, 3, 2), Item1(0, 3, 3)}}}, "first Parquet leaf event");
  Wrong(kIntegers, 3, {{{}, {Item1(1, 3, 1), Item1(0, 3, 2), Item1(0, 3, 3)}}}, "first Parquet leaf event");
  // An item continues a list that is empty or missing, on the same page or a later one.
  const std::vector<std::vector<Events>> integers{
      {{{0, 1}, Item1(1, 3, 1), Item1(0, 3, 2)}}, {{{0, 0}, Item1(1, 3, 1), Item1(0, 3, 2)}}, {{Item1(0, 3, 1), {1, 1}, Item1(0, 3, 2)}}, {{Item1(0, 3, 1), {1, 0}, Item1(0, 3, 2)}},
      {{Item1(0, 3, 1), {0, 1}}, {Item1(1, 3, 2)}}, {{Item1(0, 3, 1), {0, 1}}, {}, {Item1(1, 3, 2)}}};
  for (const auto& pages : integers) Wrong(kIntegers, 2, {pages}, "continues an absent element");
  for (const auto& events : {Events{{0, 3}, {2, 5, "a"}, {0, 5, "b"}}, {{0, 1}, {2, 5, "a"}, {0, 5, "b"}}, {{0, 5, "a"}, {2, 2}, {0, 5, "b"}}}) Wrong(kDeep, 2, {{events}}, "continues an absent element");
  // The fields of a struct say different things about the lists around them.
  const auto pair = PairOf(Type::Int64, Type::Int64);
  const Events first{Item1(0, 4, 1), Item1(1, 4, 2), Item1(0, 4, 3)};
  for (const auto& second : {Events{Item1(0, 4, 1), Item1(0, 4, 2), Item1(1, 4, 3)},                      // The same items in other lists.
                             {Item1(0, 4, 1), Item1(1, 4, 2), {0, 2}}, {Item1(0, 4, 1), Item1(1, 4, 2), {0, 1}},  // NULL in place of a struct, and an empty list.
                             {Item1(0, 4, 1), Item1(1, 4, 2), Item1(0, 4, 3), Item1(1, 4, 4)},             // Another item at the end, and another row.
                             {Item1(0, 4, 1), Item1(1, 4, 2), Item1(0, 4, 3), Item1(0, 4, 4)}})
    Wrong(pair, 2, {{first}, {second}}, "disagree");
  // Another number of rows than the row group has.
  for (const auto& events : {Events{Item1(0, 3, 1), Item1(0, 3, 2), Item1(0, 3, 3), Item1(0, 3, 4)}, {Item1(0, 3, 1), Item1(0, 3, 2), Item1(1, 3, 3)}})
    Wrong(kIntegers, 3, {{events}}, "length disagrees", {false, true});
}

// The same for a field of a struct that is read alone. Its levels go from 0 to 2 and take two bits, so a file can also say 3.
void WrongLevelsOfOneField() {
  const Field field{"v", Type::Struct({Field{"a", Type::Int64, true, {}}}), true, {}};
  const auto leaf = LeavesOf(field)[0];
  const auto sum = [&](const PageParts& page, bool version_2, size_t rows = 3) {
    Chunk chunk;
    chunk.Add(DataPage(page, version_2), rows);
    Session session(MakeTestRuntime({.cpu_threads = 2}));
    return ScanParquet(session, {InMemory(FileOf(field, rows, {chunk}))}).Select({Col("v").StructField("a").Sum().Alias("s")}).Collect();
  };
  const auto refused = [&](const PageParts& page, bool version_2, std::string_view why) {
    const auto message = Fails(ErrorCode::Invalid, [&] { sum(page, version_2); });
    if (message.find(why) == message.npos) std::fprintf(stderr, "The error is \"%s\" and not \"%s\"\n", message.c_str(), std::string(why).c_str());
    CHECK(message.find(why) != message.npos);
  };
  for (const auto coding : {LevelCoding::Runs, LevelCoding::Packed, LevelCoding::Old})
    for (const bool version_2 : {false, true}) {
      if (version_2 && coding == LevelCoding::Old) continue;
      const Events events{Item1(0, 2, 5), {0, 1}, Item1(0, 2, 7)};
      const auto right = PageOf(events, leaf, Coding::Plain, coding);
      const auto total = sum(right, version_2);
      CHECK(At(detail::Columns(total.batches()[0])[0], total.schema().fields[0].type, 0).bytes.starts_with(Number(12).bytes));
      auto high = right;
      high.definition = EncodeLevels({2, 3, 2}, 3, coding);
      refused(high, version_2, "Parquet level exceeds its schema");
      auto none = right;
      none.definition = "";
      none.values = "";
      refused(none, version_2, "truncated Parquet");
    }
}

// Texts are checked wherever they are.
void DamagedTextInside() {
  const auto pair = PairOf(Type::Int64, Type::Utf8);
  for (const std::string& text : {std::string("b\xff"), std::string("bé")}) {
    const std::vector<Value> lists{Of({Of({Leaf("a"), Leaf(text)})}), {}, Of({Of({{}, Leaf("c")})})}, structs{Of({Of({Number(1), Leaf("a")}), Of({{}, Leaf(text)})}), Of({})};
    for (const auto& [field, rows] : {std::pair{kDeep, lists}, {pair, structs}})
      for (const auto coding : CodingsOf(Type::Utf8)) {
        std::vector<Chunk> chunks;
        for (const auto& leaf : LeavesOf(field)) {
          Events events;
          for (const auto& row : rows) Shred(field, row, leaf.children, events);
          chunks.emplace_back().Add(DataPage(PageOf(events, leaf, leaf.type == Type::Utf8 ? coding : Coding::Plain)), events.size());
        }
        const auto file = FileOf(field, rows.size(), chunks);
        if (text == "bé") CheckRead(file, field, rows, "text");
        else Refused(file, field, {"Parquet column \"l\" has a string that is not valid UTF-8"});
      }
  }
}

void WrongHeaders() {
  const auto leaf = LeavesOf(kIntegers)[0];
  const auto right = PageOf({Item1(0, 3, 1), {0, 2}, Item1(1, 3, 2)}, leaf);
  CHECK(right.rows == 2 && right.nulls == 1);
  const auto read = [&](const PageParts& page, bool version_2) {
    Chunk chunk;
    chunk.Add(DataPage(page, version_2), 3);
    return FileOf(kIntegers, 2, {chunk});
  };
  for (const bool version_2 : {false, true}) CheckRead(read(right, version_2), kIntegers, {Of({Number(1)}), Of({{}, Number(2)})}, "a header");
  // The page has three items, and old versions of Arrow wrote that for the rows. Then no NULL can mean that nobody has counted them.
  for (const auto& [rows, nulls] : {std::pair{1, 1}, {0, 1}, {2, 2}, {2, 3}, {3, 1}, {2, 0}, {3, 0}, {1, 0}, {3, 2}}) {
    auto page = right;
    page.rows = rows, page.nulls = nulls;
    if (rows == 3 && nulls <= 1) CheckRead(read(page, true), kIntegers, {Of({Number(1)}), Of({{}, Number(2)})}, "a header of Arrow 11");
    else Refused(read(page, true), kIntegers, {"V2 row or null count"});
  }
  // Nobody has counted the NULLs if it is -1, but no other number below zero says anything.
  for (const auto& [rows, nulls] : {std::pair{2, -1}, {3, -1}, {1, -1}, {2, -2}, {2, INT32_MIN}}) {
    auto page = right;
    page.rows = rows, page.nulls = nulls;
    if (rows > 1 && nulls == -1) CheckRead(read(page, true), kIntegers, {Of({Number(1)}), Of({{}, Number(2)})}, "a header of parquet-java");
    else Refused(read(page, true), kIntegers, {nulls == -1 ? "V2 row or null count" : "invalid flat Parquet V2 page"});
  }
  // Nothing stands for the values, but the levels say that there are some.
  for (const auto& type : {Type(Type::Int64), Type(Type::Boolean), Type(Type::Utf8)})
    for (const auto& field : {Field{"v", type, true, {}}, Field{"v", type, false, {}}, ListOf(type)})
      for (const auto codec : {Codec::UNCOMPRESSED, Codec::SNAPPY, Codec::ZSTD}) {
        const auto value = type == Type::Utf8 ? Leaf("a") : type == Type::Boolean ? Leaf("\x01") : Number(1);
        const auto path = LeavesOf(field)[0];
        Events events;
        for (int i = 0; i < 3; ++i) Shred(field, field.type.has_list_offsets() ? Of({value}) : value, path.children, events);
        auto page = PageOf(events, path);
        page.nulls = -1, page.values = "", page.omits_nothing = true;
        Chunk chunk;
        chunk.Add(DataPage(page, true, codec), 3);
        Refused(FileOf(field, 3, {chunk}, codec), field, {"Parquet", "invalid PLAIN string count"});
      }
  // A run of eight levels more than the page has values.
  for (const bool version_2 : {false, true}) {
    auto page = right;
    *page.repetition += "\x10\x01", *page.definition += "\x10\x01";
    Refused(read(page, version_2), kIntegers, {"excess Parquet levels"});
  }
}
}  // namespace

int main() {
  const Field required{"l", Type::List(Field{"element", Type::Struct({Field{"a", Type::Int64, false, {}}}), true, {}}), false, {}};
  std::vector fields{kIntegers, kDeep, PairOf(Type::Int64, Type::Boolean, Type::List(Field{"element", Type::Utf8, true, {}})), required};
  // Structs of all kinds of values, some in a list and some in a map.
  std::vector<Field> kinds;
  for (const auto& kind : Kinds()) kinds.push_back({kind.name, kind.read, true, {}});
  const auto half = kinds.begin() + static_cast<std::ptrdiff_t>(kinds.size() / 2);
  fields.push_back(ListOf(Type::Struct({kinds.begin(), half})));
  fields.push_back({"l", Type::Map(Field{"key", Type::Utf8, false, {}}, Field{"value", Type::Struct({half, kinds.end()}), true, {}}), true, {}});
  // Structs without a list around them. Some fields are never NULL, and some structs are not.
  const Field inner{"s", Type::Struct({Field{"x", Type::Int64, true, {}}, Field{"y", Type::Utf8, false, {}}, Field{"b", Type::Boolean, true, {}},
                                       Field{"l", Type::List(Field{"element", Type::Int64, true, {}}), true, {}}}), true, {}};
  auto always = inner;
  always.name = "t", always.nullable = false;
  fields.push_back({"v", Type::Struct({Field{"a", Type::Int64, true, {}}, inner, Field{"r", Type::Int64, false, {}}, always}), true, {}});
  fields.push_back({"v", Type::Struct({Field{"a", Type::Int64, false, {}}, always}), false, {}});
  fields.push_back({"v", Type::Struct({Field{"in", Type::Struct(std::vector(kinds)), true, {}}}), true, {}});
  // Columns without any nesting, with and without NULLs.
  for (const auto& type : {Type(Type::Int64), Type(Type::Boolean), Type(Type::Utf8)}) for (const bool nullable : {false, true}) fields.push_back({"v", type, nullable, {}});
  for (const auto& field : fields) {
    RUN(PagesThatEndAnywhere(field, false, false));
    RUN(PagesThatEndAnywhere(field, false, true));
    RUN(PagesThatEndAnywhere(field, true, false));
    RUN(PagesThatEndAnywhere(field, true, false, Says::Arrow11));
    RUN(PagesThatEndAnywhere(field, true, false, Says::Java));
  }
  for (const bool in_list : {false, true}) RUN(RequiredFieldsOfAnAbsentStruct(in_list));
  for (const auto& item : kItems) {
    RUN(PagesWithoutAnyElement(item));
    RUN(ValuesBehindAPageWithoutElements(item));
    for (const bool list : {false, true}) RUN(NoReadingOnInThePageBefore(item, list));
  }
  RUN(WrongLevels());
  RUN(WrongLevelsOfOneField());
  RUN(DamagedTextInside());
  RUN(WrongHeaders());
}
