// SPDX-License-Identifier: MIT
// The footer's row groups are decoded in place. These checks compare that
// decoder with the generated Thrift reader on real and damaged footers.
#include "quixote/parquet.h"
#include "quixote/error.h"
#include "array_fixture.h"
#include "check.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "parquet/compact_reader.h"
#include "parquet/file.h"
#include "parquet/file_metadata.h"
#include "shared_subplan.h"
#include "query.h"
#include "quixote/sql.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <functional>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iostream>
#include <optional>
#include <random>
#include <thread>
#include "test_platform.h"

namespace {
using namespace quixote;
using namespace quixote::detail::parquet_scan;
namespace format = quixote::detail::parquet_format;

class MemoryFile final : public File {
 public:
  explicit MemoryFile(std::vector<std::byte> bytes) : bytes_(std::move(bytes)) {}
  int64_t size() const override { return static_cast<int64_t>(bytes_.size()); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> out) const override {
    CHECK(offset >= 0 && static_cast<size_t>(offset) <= bytes_.size() && out.size() <= bytes_.size() - offset);
    std::memcpy(out.data(), bytes_.data() + offset, out.size());
  }
 private:
  std::vector<std::byte> bytes_;
};

std::vector<std::byte> ReadAll(const std::string& path) {
  const auto file = OpenFile(path);
  std::vector<std::byte> bytes(file->size());
  file->Read(0, bytes);
  return bytes;
}

uint32_t FooterLength(const std::vector<std::byte>& file) {
  uint32_t length = 0;
  std::memcpy(&length, file.data() + file.size() - 8, 4);
  return length;
}

// The names of the columns that Quixote has no type for.
std::vector<std::string> Unread(const FileMetadata& got) {
  std::vector<std::string> names;
  if (got.unread) for (const auto& column : *got.unread) names.push_back(column.name);
  return names;
}

// Reads a footer in one piece, and again in many small ones on four threads. Wherever a piece
// begins, both ways must give the same metadata or fail alike.
FileMetadata Read(const std::vector<std::byte>& bytes, const std::optional<std::vector<std::string>>& columns = {}) {
  const MemoryFile file(bytes);
  std::optional<FileMetadata> whole;
  std::exception_ptr error;
  std::string message;
  ErrorCode code{};
  try { whole = ReadMetadata(file, columns); }
  catch (const EngineError& e) { error = std::current_exception(); message = e.what(); code = e.code(); }
  for (const size_t piece_bytes : {40, 333}) {
    const Share share{[](size_t helpers, const std::function<void()>& work) {
      std::vector<std::thread> threads;
      for (size_t i = 0; i < std::min<size_t>(helpers, 3); ++i) threads.emplace_back(work);
      work();
      for (auto& thread : threads) thread.join();
    }, piece_bytes};
    try {
      const auto split = ReadMetadata(file, columns, nullptr, share);
      CHECK(whole && split.schema == whole->schema && split.groups.size() == whole->groups.size());
      CHECK(Unread(split) == Unread(*whole));
      for (size_t g = 0; g < split.groups.size(); ++g) {
        const auto &a = split.groups[g], &b = whole->groups[g];
        CHECK(a.rows == b.rows && a.ordinal == b.ordinal && a.index == b.index && a.indexed == b.indexed);
        for (size_t c = 0; c < split.schema.fields.size(); ++c)
          CHECK(a.Column(c) == b.Column(c) && a.Indexes(c) == b.Indexes(c) && a.Nested(c) == b.Nested(c));
      }
    } catch (const EngineError& e) {
      CHECK(!whole && message == e.what() && code == e.code());
    }
  }
  if (error) std::rethrow_exception(error);
  return std::move(*whole);
}

// The whole footer through the generated reader, or nothing if it rejects it.
std::optional<format::FileMetaData> Reference(const std::vector<std::byte>& file) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  const auto length = FooterLength(file);
  auto* start = reinterpret_cast<uint8_t*>(const_cast<std::byte*>(file.data())) + file.size() - 8 - length;
  format::FileMetaData parsed;
  try {
    auto input = std::make_shared<Transport>(start, length, Transport::OBSERVE);
    quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> protocol(input);
    parsed.read(&protocol);
    if (input->available_read()) return {};
  } catch (const quixote_thrift::thrift::TException&) {
    return {};
  }
  return parsed;
}

// Every field is a single column, so field `i` is leaf `i`. A repeated leaf is a list.
bool Flat(const format::FileMetaData& ref) {
  if (ref.schema.empty()) return false;
  for (size_t i = 1; i < ref.schema.size(); ++i)
    if (!ref.schema[i].__isset.type || ref.schema[i].repetition_type == format::FieldRepetitionType::REPEATED)
      return false;
  return true;
}

bool Encrypted(const format::FileMetaData& ref) {
  for (const auto& group : ref.row_groups)
    for (const auto& chunk : group.columns)
      if (chunk.__isset.crypto_metadata || chunk.__isset.encrypted_column_metadata) return true;
  return false;
}

// `leaves[c]` is the schema leaf behind selected column `c`.
void Compare(const FileMetadata& got, const format::FileMetaData& ref, const std::vector<size_t>& leaves) {
  CHECK(got.groups.size() == ref.row_groups.size());
  int64_t rows = 0;
  for (size_t g = 0; g < got.groups.size(); ++g) {
    const auto& group = got.groups[g];
    const auto& wire = ref.row_groups[g];
    CHECK(group.rows == wire.num_rows && group.ordinal == static_cast<uint64_t>(rows));
    CHECK(got.schema.fields.size() == leaves.size());
    for (size_t c = 0; c < leaves.size(); ++c) {
      const auto& range = group.Column(c);
      const auto& chunk = wire.columns[leaves[c]];
      const auto& column = chunk.meta_data;
      auto offset = column.data_page_offset;
      if (column.__isset.dictionary_page_offset) offset = std::min(offset, column.dictionary_page_offset);
      if (column.__isset.index_page_offset) offset = std::min(offset, column.index_page_offset);
      CHECK(range.offset == offset && range.length == column.total_compressed_size);
      CHECK(range.values == column.num_values && range.uncompressed_bytes == column.total_uncompressed_size);
      int64_t data_pages = 0;
      for (const auto& pages : column.encoding_stats)
        if (pages.page_type == format::PageType::DATA_PAGE || pages.page_type == format::PageType::DATA_PAGE_V2)
          data_pages += std::max(pages.count, 0);
      CHECK(range.data_pages == data_pages);
      CHECK(range.external == !chunk.file_path.empty());
      const bool indexed = chunk.__isset.offset_index_offset && chunk.__isset.offset_index_length;
      if (indexed) {
        CHECK(group.indexed);
        CHECK(group.Indexes(c).offsets.offset == chunk.offset_index_offset &&
              group.Indexes(c).offsets.length == chunk.offset_index_length);
        CHECK(range.offset_index == group.Indexes(c).offsets);
        CHECK(group.Indexes(c).data_offset == column.data_page_offset);
      }
      const bool usable = column.__isset.statistics && column.num_values == wire.num_rows;
      const auto& stats = column.statistics;
      const bool counted = usable && stats.__isset.null_count && stats.null_count >= 0 &&
                           stats.null_count <= wire.num_rows;
      CHECK(range.null_count == (counted ? stats.null_count : -1));
      const bool type_order = ref.column_orders.size() == wire.columns.size() &&
          ref.column_orders[leaves[c]].__isset.TYPE_ORDER &&
          !ref.column_orders[leaves[c]].__isset.IEEE_754_TOTAL_ORDER &&
          !ref.column_orders[leaves[c]].__isset.INT96_TIMESTAMP_ORDER;
      if (usable && type_order && (stats.__isset.min_value || stats.__isset.max_value) &&
          column.type != format::Type::BOOLEAN) {
        CHECK(range.lower.has_value() == stats.__isset.min_value && range.upper.has_value() == stats.__isset.max_value);
        if (range.lower) CHECK(*range.lower == stats.min_value);
        if (range.upper) CHECK(*range.upper == stats.max_value);
      }
    }
    rows += group.rows;
  }
}

std::vector<size_t> AllLeaves(const format::FileMetaData& ref) {
  std::vector<size_t> leaves(ref.schema.size() - 1);
  for (size_t i = 0; i < leaves.size(); ++i) leaves[i] = i;
  return leaves;
}

// Without the columns that Quixote has no type for. A damaged footer can say that a column is one of these.
std::vector<size_t> ReadLeaves(const FileMetadata& got, const format::FileMetaData& ref) {
  const auto unread = Unread(got);
  auto leaves = AllLeaves(ref);
  std::erase_if(leaves, [&](size_t leaf) { return std::ranges::find(unread, ref.schema[leaf + 1].name) != unread.end(); });
  CHECK(leaves.size() + unread.size() == ref.schema.size() - 1);
  return leaves;
}

// Undamaged files: every column, then a reordered subset.
void MatchesGeneratedReader(const std::vector<std::byte>& bytes) {
  const auto ref = Reference(bytes);
  CHECK(ref && Flat(*ref));
  const auto all = Read(bytes);
  Compare(all, *ref, AllLeaves(*ref));
  for (size_t c = 0; c < all.schema.fields.size(); ++c) all.columns->Keep(c);
  Compare(all, *ref, AllLeaves(*ref));
  const auto fields = ref->schema.size() - 1;
  if (fields < 2) return;
  std::vector<std::string> names{ref->schema[fields].name, ref->schema[1].name};
  const auto subset = Read(bytes, names);
  CHECK(subset.schema.fields.size() == 2 && subset.schema.fields[0].name == names[0]);
  Compare(subset, *ref, {fields - 1, 0});
}

// True for the errors raised while decoding Thrift bytes, as opposed to checking what they say.
bool Undecodable(std::string_view message) {
  for (std::string_view part : {" in Parquet metadata", "Parquet metadata ends", "Parquet metadata lacks",
                                "Parquet metadata is nested", "invalid Parquet row group metadata"})
    if (message.find(part) != message.npos) return true;
  return false;
}

// Damaged footers must be rejected or decoded within bounds. When both
// readers accept one, they must still agree.
void SurvivesDamage(const std::vector<std::byte>& original, std::mt19937& random, int rounds,
                    int& accepted, int& rejected) {
  const auto length = FooterLength(original);
  const auto start = original.size() - 8 - length;
  for (int round = 0; round < rounds; ++round) {
    auto bytes = original;
    const auto at = start + random() % length;
    switch (random() % 3) {
      case 0: bytes[at] = static_cast<std::byte>(random()); break;
      case 1: bytes[at] ^= static_cast<std::byte>(1u << (random() % 8)); break;
      default: {
        // Drop bytes from the middle of the footer and correct its length.
        const auto drop = std::min<size_t>(1 + random() % 4, original.size() - 8 - at);
        bytes.erase(bytes.begin() + at, bytes.begin() + at + drop);
        const auto shorter = static_cast<uint32_t>(length - drop);
        std::memcpy(bytes.data() + bytes.size() - 8, &shorter, 4);
      }
    }
    if (FooterLength(bytes) == 0) continue;
    const auto ref = Reference(bytes);
    std::optional<FileMetadata> got;
    try {
      got = Read(bytes);
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid || error.code() == ErrorCode::NotImplemented);
      // Only the file's meaning may be rejected once the generated reader has decoded it.
      CHECK(!ref || !Undecodable(error.what()));
      ++rejected;
      continue;
    }
    ++accepted;
    // The first pass has checked every chunk, so decoding the columns cannot fail.
    for (const auto& group : got->groups)
      for (size_t c = 0; c < got->schema.fields.size(); ++c) { group.Column(c); group.Indexes(c); group.Nested(c); }
    if (ref && Flat(*ref) && !Encrypted(*ref)) Compare(*got, *ref, ReadLeaves(*got, *ref));
  }
}

// Replaces the file's footer with `footer`, writing its top-level fields in
// the given order. A field ID may repeat; `second_schema` is then written for
// the second occurrence of the schema.
std::vector<std::byte> WithFooter(const std::vector<std::byte>& file, const format::FileMetaData& footer,
                                  std::initializer_list<int> order,
                                  const std::vector<format::SchemaElement>* second_schema = nullptr) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  using namespace quixote_thrift::thrift::protocol;
  auto encoded = std::make_shared<Transport>();
  TCompactProtocolT<Transport> out(encoded);
  auto list = [&](const char* name, int16_t id, const auto& values) {
    out.writeFieldBegin(name, T_LIST, id);
    out.writeListBegin(T_STRUCT, static_cast<uint32_t>(values.size()));
    for (const auto& value : values) value.write(&out);
    out.writeListEnd();
    out.writeFieldEnd();
  };
  out.writeStructBegin("FileMetaData");
  int schemas = 0;
  for (const int id : order) {
    switch (id) {
      case 1: out.writeFieldBegin("version", T_I32, 1); out.writeI32(footer.version); out.writeFieldEnd(); break;
      case 2: list("schema", 2, schemas++ && second_schema ? *second_schema : footer.schema); break;
      case 3: out.writeFieldBegin("num_rows", T_I64, 3); out.writeI64(footer.num_rows); out.writeFieldEnd(); break;
      case 4: list("row_groups", 4, footer.row_groups); break;
      case 5: list("key_value_metadata", 5, footer.key_value_metadata); break;
      case 7: list("column_orders", 7, footer.column_orders); break;
      // Readers pass over a field of another type than they expect. But the number of the next
      // field is written as the difference to this one.
      case 40: out.writeFieldBegin("row_groups", T_I32, 4); out.writeI32(0); out.writeFieldEnd(); break;
      default: CHECK(false);
    }
  }
  out.writeFieldStop();
  out.writeStructEnd();
  uint8_t* data;
  uint32_t length;
  encoded->getBuffer(&data, &length);
  std::vector<std::byte> result(file.begin(), file.end() - 8 - FooterLength(file));
  const auto* bytes = reinterpret_cast<const std::byte*>(data);
  result.insert(result.end(), bytes, bytes + length);
  for (int i = 0; i < 4; ++i) result.push_back(std::byte(length >> (8 * i)));
  for (const char c : {'P', 'A', 'R', '1'}) result.push_back(std::byte(c));
  return result;
}

bool Rejected(const std::vector<std::byte>& bytes) {
  try { Read(bytes); }
  catch (const EngineError& error) { return error.code() == ErrorCode::Invalid; }
  return false;
}

// Thrift lets a struct's fields come in any order and repeat, the last one
// winning. Writers emit them in ascending order, which takes a shorter path.
void FieldOrderDoesNotChangeTheResult(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref && Flat(*ref) && ref->row_groups.size() > 1);
  const auto canonical = Read(file);
  for (const auto order : {std::initializer_list<int>{1, 2, 3, 4, 5, 7}, {1, 2, 4, 3, 5, 7}, {4, 7, 5, 3, 2, 1}}) {
    const auto reordered = WithFooter(file, *ref, order);
    const auto parsed = Reference(reordered);
    CHECK(parsed);
    const auto got = Read(reordered);
    Compare(got, *parsed, AllLeaves(*parsed));
    CHECK(got.groups.size() == canonical.groups.size() && got.schema == canonical.schema);
  }
  // A second schema after the row groups replaces the first. Here it marks
  // the first column unsigned, which no check on the column chunks can see.
  auto annotated = ref->schema;
  annotated[1].__set_converted_type(format::ConvertedType::UINT_64);
  CHECK(!canonical.schema.fields[0].type.is_unsigned_integer());
  const auto repeated = WithFooter(file, *ref, {1, 2, 3, 4, 2, 5, 7}, &annotated);
  CHECK(Read(repeated).schema.fields[0].type.is_unsigned_integer());
  CHECK(Rejected(WithFooter(file, *ref, {1, 2, 3, 4, 4, 5, 7})));
  // A first schema that does not describe the row groups must not fail the
  // file when a later one does: one with another column name, one too narrow.
  for (int narrow = 0; narrow < 2; ++narrow) {
    auto first = *ref;
    if (narrow) {
      first.schema.resize(2);
      first.schema.front().__set_num_children(1);
    } else {
      first.schema[1].__set_name("old");
    }
    const auto replaced = WithFooter(file, first, {1, 2, 3, 4, 2, 5, 7}, &ref->schema);
    const auto parsed = Reference(replaced);
    CHECK(parsed && parsed->schema[1].name == ref->schema[1].name);
    Compare(Read(replaced), *parsed, AllLeaves(*parsed));
    const std::vector<std::string> named{ref->schema[1].name};
    CHECK(Read(replaced, named).schema.fields.size() == 1);
  }
}

// A row group whose column list does not fit the schema is rejected.
void ColumnCountMustFitTheSchema(const std::vector<std::byte>& file) {
  auto ref = Reference(file);
  CHECK(ref);
  for (auto& group : ref->row_groups) group.columns.clear();
  CHECK(Rejected(WithFooter(file, *ref, {1, 2, 3, 4, 5, 7})));
  ref = Reference(file);
  ref->row_groups.back().columns.push_back(ref->row_groups.back().columns.front());
  CHECK(Rejected(WithFooter(file, *ref, {1, 2, 3, 4, 5, 7})));
}

// A statistic can hold any bytes, also those of a whole row group. A piece that begins there
// decodes without an error and then goes on in the wrong place.
void StatisticsThatLookLikeRowGroups(const std::vector<std::byte>& file) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  auto ref = Reference(file);
  CHECK(ref);
  std::mt19937 random(11);
  for (const int depth : {1, 2, 3}) {
    // Each round puts the encoded groups of the one before into the statistics.
    auto encoded = std::make_shared<Transport>();
    quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> out(encoded);
    for (int i = 0; i < 1 + depth % 2; ++i) ref->row_groups[i].write(&out);
    const auto fake = encoded->getBufferAsString();
    for (auto& group : ref->row_groups)
      for (auto& chunk : group.columns) {
        auto& stats = chunk.meta_data.statistics;
        chunk.meta_data.__isset.statistics = true;
        const auto begin = random() % 3 ? 0 : random() % fake.size();
        if (random() % 2) stats.__set_min_value(fake.substr(begin));
        if (random() % 2) stats.__set_max_value(fake.substr(0, random() % fake.size()) + fake);
      }
    const auto changed = WithFooter(file, *ref, {1, 2, 3, 4, 5, 7});
    const auto parsed = Reference(changed);
    CHECK(parsed);
    Compare(Read(changed), *parsed, AllLeaves(*parsed));
    if (depth == 3) break;
    for (auto& group : ref->row_groups)
      for (auto& chunk : group.columns)
        if (random() % 2) chunk.meta_data.statistics.__isset.max_value = false;
  }
}

std::vector<FileMetadata> DecodeTogether(const std::vector<const std::vector<std::byte>*>& files, const Share& share,
                                         const std::optional<std::vector<std::string>>& columns = {}, bool each_whole = false) {
  FooterReader reader(files.size());
  std::vector<Footer> footers;
  for (const auto* file : files) footers.push_back(reader.Read(MemoryFile(*file)));
  return DecodeFooters(std::move(footers), columns, nullptr, share, nullptr, {}, false, each_whole);
}

// Splitting a footer changes nothing but the time, so a mistake there can hide. Every piece of
// an ordinary file must be of use. The first column's offset differs from group to group.
void PiecesAreOfUse(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref && ref->row_groups.size() > 1);
  Share::Counts counts;
  size_t most = 0;
  const Share share{[&](size_t helpers, const std::function<void()>& work) { most = std::max(most, helpers); work(); },
                    FooterLength(file) / 6, &counts};
  CHECK(ReadMetadata(MemoryFile(file), {}, nullptr, share).groups.size() == ref->row_groups.size());
  CHECK(most >= 1 && counts.read_again == 0);
  // The files of a data set are read together, after the first. None is worth it if they are small.
  const std::vector<const std::vector<std::byte>*> files(8, &file);
  const auto calls = [&](size_t piece_bytes) {
    size_t calls = 0;
    DecodeTogether(files, {[&](size_t, const std::function<void()>& work) { ++calls; work(); }, piece_bytes, &counts});
    return calls;
  };
  CHECK(calls(2 * FooterLength(file)) == 1 && calls(100 * FooterLength(file)) == 0 && counts.read_again == 0);
  // Each file could keep a thread busy. Still only a few are woken, because the query needs them next.
  const std::vector<const std::vector<std::byte>*> many(100, &file);
  most = 0;
  DecodeTogether(many, {share.run, FooterLength(file) / 2});
  CHECK(most > 1 && most < 32);
}

// A footer can be made so that every piece begins at a wrong guess that seems to go on to the
// end. All of them together must not look at more than the footer.
void WrongGuessesEndSoon(const std::vector<std::byte>& file) {
  auto ref = Reference(file);
  CHECK(ref && ref->schema.size() == 4);
  // The start of a row group with three columns. The first has no offset yet, but a field that
  // nobody knows: a list of bytes up to the end of these.
  std::string bytes(60'000, '\0');
  for (size_t at = 0; at + 200 < bytes.size(); at += 100) {
    const auto rest = static_cast<uint32_t>(bytes.size() - at - 12);
    const uint8_t start[]{0x19, 0x3c, 0x26, 0x00, 0x09, 0xc6, 0x01, 0xf3,
                          uint8_t(rest | 0x80), uint8_t(rest >> 7 | 0x80), uint8_t(rest >> 14)};
    std::memcpy(bytes.data() + at, start, sizeof(start));
  }
  for (const size_t groups : {16, 1}) {
    ref->row_groups.resize(groups);
    ref->num_rows = 0;
    for (const auto& group : ref->row_groups) ref->num_rows += group.num_rows;
    auto& stats = ref->row_groups.front().columns.front().meta_data;
    stats.__isset.statistics = true;
    stats.statistics.__set_min_value(bytes);
    const auto changed = WithFooter(file, *ref, {1, 2, 3, 4, 5, 7});
    Share::Counts counts;
    const Share share{[](size_t, const std::function<void()>& work) { work(); }, 100, &counts};
    CHECK(ReadMetadata(MemoryFile(changed), {}, nullptr, share).groups.size() == groups);
    CHECK(counts.looked_at <= FooterLength(changed));
    Compare(ReadMetadata(MemoryFile(changed), {}, nullptr, share), *ref, AllLeaves(*ref));
  }
}

// Every second file has a second schema, which shows only after its row groups. So the files
// after it cannot use what was read of them together.
void OddFilesCostLittle(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref);
  const auto plain = WithFooter(file, *ref, {1, 2, 3, 4, 5, 7});
  const auto odd = WithFooter(file, *ref, {1, 2, 3, 4, 2, 40, 5, 7}, &ref->schema);
  std::vector<const std::vector<std::byte>*> files;
  size_t bytes = 0;
  for (int i = 0; i < 200; ++i) bytes += FooterLength(*files.emplace_back(i % 2 ? &odd : &plain));
  Share::Counts counts;
  size_t calls = 0;
  const Share share{[&](size_t, const std::function<void()>& work) { ++calls; work(); }, 200, &counts};
  CHECK(DecodeTogether(files, share).size() == 200 && counts.looked_at <= 5 * bytes);
  // After a single one, more and more files are read together again.
  std::ranges::fill(files, &plain);
  files[1] = &odd;
  calls = 0;
  CHECK(DecodeTogether(files, share).size() == 200 && calls < 30);
}

// Several writers take turns, and each one has a schema of its own. The files are read together all the same. With more writers
// than one remembers, they are still right.
void WritersTakeTurns(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref);
  std::vector<std::vector<std::byte>> writers;
  for (size_t w = 0; w < 40; ++w) {
    auto own = *ref;
    own.key_value_metadata.emplace_back().key = "writer " + std::to_string(w);
    own.row_groups.resize(1 + w % 3);
    own.num_rows = 0;
    for (const auto& group : own.row_groups) own.num_rows += group.num_rows;
    if (w % 2) own.schema[1].__set_converted_type(format::ConvertedType::UINT_64);
    writers.push_back(WithFooter(file, own, {1, 2, 3, 4, 5, 7}));
  }
  for (const size_t count : {2, 3, 40}) {
    std::vector<const std::vector<std::byte>*> files;
    for (size_t f = 0; f < 120; ++f) files.push_back(&writers[f % count]);
    size_t calls = 0;
    const Share share{[&](size_t, const std::function<void()>& work) { ++calls; work(); }, 200};
    for (const bool each_whole : {false, true}) {
      calls = 0;
      const auto got = DecodeTogether(files, share, {}, each_whole);
      CHECK(got.size() == files.size());
      for (size_t f = 0; f < files.size(); ++f) {
        CHECK(got[f].groups.size() == 1 + f % count % 3);
        CHECK(got[f].schema.fields[0].type.is_unsigned_integer() == (f % count % 2 == 1));
      }
      if (count < 4) CHECK(calls <= count + 2);
    }
  }
}

// Files of one data set, decoded together. Each one gives what it gives alone with the columns
// of the data set, or with all that it has, or the first that cannot be read fails all of them.
void DataSets(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref);
  auto fewer = *ref;
  fewer.row_groups.resize(3);
  fewer.num_rows = 0;
  for (const auto& group : fewer.row_groups) fewer.num_rows += group.num_rows;
  auto other = *ref;  // The same columns, but other bytes before and after the row groups.
  other.key_value_metadata.emplace_back();
  other.key_value_metadata.back().key = "note";
  auto wrong = *ref;
  wrong.num_rows += 1;
  auto unsigned_keys = *ref;  // Another type for the first column.
  unsigned_keys.schema[1].__set_converted_type(format::ConvertedType::UINT_64);
  auto turned = *ref;  // The columns in another order.
  std::swap(turned.schema[1], turned.schema[3]);
  for (auto& group : turned.row_groups) std::swap(group.columns[0], group.columns[2]);
  auto narrow = *ref;  // One column less.
  narrow.schema.pop_back();
  narrow.schema.front().__set_num_children(2);
  narrow.column_orders.pop_back();
  for (auto& group : narrow.row_groups) group.columns.pop_back();
  const auto a = WithFooter(file, *ref, {1, 2, 3, 4, 5, 7}), b = WithFooter(file, fewer, {1, 2, 3, 4, 5, 7}),
      c = WithFooter(file, other, {1, 2, 3, 4, 5, 7}), late = WithFooter(file, *ref, {1, 2, 4, 3, 5, 7}),
      repeated = WithFooter(file, *ref, {1, 2, 3, 4, 2, 5, 7}, &unsigned_keys.schema),
      // Before and after the row groups it has the same bytes as the first, and yet another schema.
      hidden = WithFooter(file, *ref, {1, 2, 3, 4, 2, 40, 5, 7}, &unsigned_keys.schema),
      retyped = WithFooter(file, unsigned_keys, {1, 2, 3, 4, 5, 7}), other_order = WithFooter(file, turned, {1, 2, 3, 4, 5, 7}),
      bad = WithFooter(file, wrong, {1, 2, 3, 4, 5, 7}), two = WithFooter(file, narrow, {1, 2, 3, 4, 5, 7});
  auto damaged = a;
  damaged[damaged.size() - 8 - FooterLength(a) / 2] ^= std::byte{0xff};
  const Share share{[](size_t helpers, const std::function<void()>& work) {
    std::vector<std::thread> threads;
    for (size_t i = 0; i < std::min<size_t>(helpers, 3); ++i) threads.emplace_back(work);
    work();
    for (auto& thread : threads) thread.join();
  }, 200};
  const std::array<const std::vector<std::byte>*, 11> kinds{&a, &b, &c, &late, &repeated, &hidden, &retyped, &other_order,
                                                            &bad, &damaged, &two};
  std::mt19937 random(5);
  int read = 0, failed = 0;
  for (int round = 0; round < 300; ++round) {
    std::vector<const std::vector<std::byte>*> files;
    // Mostly files with one schema, as in a real data set, and few that cannot be read.
    for (size_t i = 1 + random() % 12; i > 0; --i)
      files.push_back(kinds[random() % 3 ? random() % 2 : random() % (round % 3 ? 8 : 11)]);
    // All columns, or some in an order of their own.
    std::optional<std::vector<std::string>> columns;
    if (round % 4 == 0) columns = {"w", "k"};
    auto names = columns;
    const bool each_whole = !columns && round % 2;
    std::vector<FileMetadata> alone;
    std::string message;
    try {
      for (const auto* one : files) {
        alone.push_back(ReadMetadata(MemoryFile(*one), names));
        if (each_whole) continue;
        if (!names) {
          names.emplace();
          for (const auto& field : alone.front().schema.fields) names->push_back(field.name);
        }
        // Without a projection, all files have as many columns as the first.
        if (!columns && Reference(*one)->schema.size() != names->size() + 1)
          throw EngineError(ErrorCode::Invalid, "unexpected Parquet column: w");
      }
    } catch (const EngineError& error) { message = error.what(); }
    for (const auto& how : {Share{}, share}) {
      try {
        const auto together = DecodeTogether(files, how, columns, each_whole);
        CHECK(message.empty() && together.size() == alone.size());
        for (size_t f = 0; f < alone.size(); ++f) {
          CHECK(together[f].schema == alone[f].schema && together[f].groups.size() == alone[f].groups.size());
          for (size_t g = 0; g < alone[f].groups.size(); ++g)
            for (size_t column = 0; column < alone[f].schema.fields.size(); ++column)
              CHECK(together[f].groups[g].Column(column) == alone[f].groups[g].Column(column) &&
                    together[f].groups[g].Indexes(column) == alone[f].groups[g].Indexes(column));
        }
        ++read;
      } catch (const EngineError& error) {
        CHECK(message == error.what());
        ++failed;
      }
    }
  }
  CHECK(read > 100 && failed > 50);
}

// The number in its header says where the list of row groups ends, not what follows. With one
// row group more than it says, the last one looks like any other but is not part of the list.
void CountEndsTheList(const std::vector<std::byte>& file) {
  const auto ref = Reference(file);
  CHECK(ref && ref->row_groups.size() == 16);
  auto bytes = WithFooter(file, *ref, {1, 2, 3, 4});
  // Field 4, a list of 16 structs, and in the first the same with three columns.
  const std::array<std::byte, 5> header{std::byte{0x19}, std::byte{0xfc}, std::byte{16}, std::byte{0x19}, std::byte{0x3c}};
  const auto at = std::ranges::search(bytes, header).begin();
  CHECK(at != bytes.end());
  for (const int count : {15, 17, 1, 0}) {
    at[2] = std::byte(count);
    CHECK(Rejected(bytes));
  }
  at[2] = std::byte{16};
  CHECK(Read(bytes).groups.size() == 16);
  auto none = *ref;
  none.row_groups.clear();
  none.num_rows = 0;
  CHECK(Read(WithFooter(file, none, {1, 2, 3, 4, 5, 7})).groups.empty());
}

// The footer of a file with one column `v`, written by hand, so that anything can be wrong in it.
struct SmallFooter {
  std::string without;                   // One field, such as "column 7".
  int32_t version = 1, children = 1;
  int64_t rows = 10, group_rows = 10;
  std::vector<int32_t> types{2};         // One list of columns for each. INT64 is right.
  std::vector<std::string> paths{"v"};   // One path for each. The last one counts.
  std::vector<int32_t> encodings{0};     // One list for each. PLAIN is right.
  bool encrypted_column = false, encrypted_file = false, no_schema = false;
  int nested = 0;                        // Structs inside one another, in a field that nobody knows.
  std::string after;                     // Bytes behind the footer that its length includes.
};

std::vector<std::byte> Write(const SmallFooter& f) {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  using namespace quixote_thrift::thrift::protocol;
  auto encoded = std::make_shared<Transport>();
  TCompactProtocolT<Transport> out(encoded);
  const auto field = [&](const char* in, int16_t id, TType type, const auto& value) {
    if (f.without == std::string(in) + " " + std::to_string(id)) return;
    out.writeFieldBegin("", type, id);
    value();
    out.writeFieldEnd();
  };
  const auto i32 = [&](const char* in, int16_t id, int32_t v) { field(in, id, T_I32, [&] { out.writeI32(v); }); };
  const auto i64 = [&](const char* in, int16_t id, int64_t v) { field(in, id, T_I64, [&] { out.writeI64(v); }); };
  const auto list = [&](const char* in, int16_t id, TType type, uint32_t size, const auto& values) {
    field(in, id, T_LIST, [&] { out.writeListBegin(type, size); values(); out.writeListEnd(); });
  };
  const auto structure = [&](const auto& fields) { out.writeStructBegin(""); fields(); out.writeFieldStop(); out.writeStructEnd(); };
  structure([&] {
    i32("file", 1, f.version);
    list("file", 2, T_STRUCT, f.no_schema ? 0 : 2, [&] {
      if (f.no_schema) return;
      structure([&] { field("root", 4, T_STRING, [&] { out.writeString(std::string("schema")); }); i32("root", 5, f.children); });
      structure([&] { i32("leaf", 1, 2); i32("leaf", 3, 0); field("leaf", 4, T_STRING, [&] { out.writeString(std::string("v")); }); });
    });
    i64("file", 3, f.rows);
    list("file", 4, T_STRUCT, 1, [&] {
      structure([&] {
        for (const auto type : f.types)
          list("group", 1, T_STRUCT, 1, [&] {
            structure([&] {
              i64("chunk", 2, 4);
              field("chunk", 3, T_STRUCT, [&] {
                structure([&] {
                  i32("column", 1, type);
                  for (const auto encoding : f.encodings) list("column", 2, T_I32, 1, [&] { out.writeI32(encoding); });
                  for (const auto& path : f.paths) list("column", 3, T_STRING, 1, [&] { out.writeString(path); });
                  i32("column", 4, 0);
                  for (const int16_t id : {5, 6, 7}) i64("column", id, 10);
                  i64("column", 9, 4);
                });
              });
              if (f.encrypted_column) field("chunk", 8, T_STRUCT, [&] { structure([] {}); });
            });
          });
        i64("group", 2, 100);
        i64("group", 3, f.group_rows);
      });
    });
    if (f.encrypted_file) field("file", 8, T_STRUCT, [&] { structure([] {}); });
    if (f.nested) {
      for (int i = 0; i < f.nested; ++i) { out.writeFieldBegin("", T_STRUCT, 99); out.writeStructBegin(""); }
      for (int i = 0; i < f.nested; ++i) { out.writeFieldStop(); out.writeStructEnd(); out.writeFieldEnd(); }
    }
  });
  uint8_t* data;
  uint32_t length;
  encoded->getBuffer(&data, &length);
  std::string file = "PAR1" + std::string(100, ' ') + std::string(reinterpret_cast<char*>(data), length) + f.after;
  length += static_cast<uint32_t>(f.after.size());
  for (int i = 0; i < 4; ++i) file += static_cast<char>(length >> (8 * i));
  file += "PAR1";
  const auto* bytes = reinterpret_cast<const std::byte*>(file.data());
  return {bytes, bytes + file.size()};
}

// The error, or nothing if the footer is accepted.
std::string Refusal(const std::vector<std::byte>& file) {
  try { Read(file); } catch (const EngineError& error) { return error.what(); }
  return {};
}

// One thing at a time is wrong, and the error names it.
void EveryCheckIsMade() {
  const auto refused = [](const SmallFooter& footer, std::string_view why) {
    CHECK(Refusal(Write(footer)).find(why) != std::string::npos);
  };
  CHECK(Refusal(Write({})).empty());
  for (const auto field : {"group 1", "group 2", "group 3", "chunk 2", "column 1", "column 2", "column 3", "column 4",
                           "column 5", "column 6", "column 7", "column 9"})
    refused({.without = field}, "required field");
  refused({.without = "chunk 3"}, "missing Parquet column metadata");
  refused({.types = {1}}, "disagrees with schema");
  refused({.paths = {"w"}}, "disagrees with schema");
  // What comes again replaces what was there, whether the first or the last is wrong.
  refused({.types = {2, 1}}, "disagrees with schema");
  refused({.paths = {"v", "w"}}, "disagrees with schema");
  CHECK(Refusal(Write({.types = {1, 2}})).empty() && Refusal(Write({.paths = {"w", "v"}})).empty());
  // The type of an encrypted column cannot be known. Reading the column fails later.
  CHECK(Refusal(Write({.types = {1}, .encrypted_column = true})).empty());
  for (const bool good : {false, true}) {
    const auto metadata = Read(Write({.encodings = good ? std::vector{99, 0} : std::vector{0, 99}}));
    CHECK(metadata.groups.front().Column(0).supported_encoding == good);
  }
  refused({.version = 3}, "version");
  refused({.children = 2}, "schema nesting");
  refused({.children = 0}, "child count");
  refused({.no_schema = true}, "missing Parquet schema");
  refused({.group_rows = 11}, "row counts disagree");
  refused({.encrypted_file = true}, "encrypted");
  refused({.after = "x"}, "trailing bytes");
  // Each level takes some of the stack, so a file may not have as many as it likes.
  CHECK(Refusal(Write({.nested = 60})).empty());
  for (const int nested : {70, 100'000}) refused({.nested = nested}, "nested too deeply");
  auto file = Write({});
  file[file.size() - 1] = std::byte('E');
  CHECK(Refusal(file).find("encrypted") != std::string::npos);
  CHECK(Refusal({file.begin(), file.begin() + 11}).find("too short") != std::string::npos);
}

// Offsets and lengths are checked when a column is read. Until then they can be anything.
void OffsetsCanBeAnything(const std::vector<std::byte>& file) {
  auto ref = Reference(file);
  CHECK(ref);
  struct Case { int64_t dictionary, data, length, dictionary_bytes; };
  for (const auto& [dictionary, data, length, bytes] :
       {Case{4, 40, 100, 36}, Case{4, 40, 10, 10}, Case{4, 40, -5, 0}, Case{40, 4, 100, 0}, Case{0, INT64_MAX, INT64_MAX, INT64_MAX},
        Case{INT64_MIN, INT64_MAX, 100, 0}, Case{INT64_MAX, INT64_MIN, 100, 0}}) {
    auto& column = ref->row_groups[0].columns[0].meta_data;
    column.__set_dictionary_page_offset(dictionary);
    column.data_page_offset = data;
    column.total_compressed_size = length;
    CHECK(Read(WithFooter(file, *ref, {1, 2, 3, 4, 5, 7})).groups[0].Column(0).dictionary_bytes == bytes);
  }
}

// Integers of one to ten bytes, read and passed over, against the generated writer. The
// reader loads eight bytes at once, also when the integer is the last value.
void IntegersOfEveryLength() {
  using Transport = quixote_thrift::thrift::transport::TMemoryBuffer;
  std::mt19937_64 random(3);
  std::vector<int64_t> values{0, -1, 1, INT64_MIN, INT64_MAX, INT32_MIN, INT32_MAX};
  for (int bits = 1; bits < 63; ++bits)
    for (const int64_t v : {int64_t{1} << bits, (int64_t{1} << bits) - 1, -(int64_t{1} << bits), int64_t(random() >> bits)})
      values.push_back(v);
  for (const auto value : values) {
    auto encoded = std::make_shared<Transport>();
    quixote_thrift::thrift::protocol::TCompactProtocolT<Transport> out(encoded);
    out.writeI64(value);
    uint8_t* data;
    uint32_t length;
    encoded->getBuffer(&data, &length);
    std::vector<uint8_t> bytes(data, data + length);
    // What follows must not matter, whether it looks like the end of an integer or not.
    for (const uint8_t next : {0x00, 0xff}) {
      bytes.resize(length);
      bytes.resize(length + CompactReader::kPadding, next);
      CompactReader read(bytes.data(), bytes.data() + length), skip = read;
      CHECK(read.Int64() == value && !read.remaining());
      skip.SkipInteger();
      CHECK(!skip.remaining());
      if (value == int32_t(value)) CHECK(CompactReader(bytes.data(), bytes.data() + length).Int32() == value);
      CompactReader cut(bytes.data(), bytes.data() + length - 1);
      for (const bool skipped : {false, true}) {
        bool failed = false;
        try { skipped ? cut.SkipInteger() : void(cut.Int64()); }
        catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
        CHECK(failed);
      }
    }
  }
  // Eleven bytes are too many for any integer.
  std::vector<uint8_t> endless(24, 0x80);
  endless.back() = 0;
  for (const bool skipped : {false, true}) {
    CompactReader in(endless.data(), endless.data() + 16);
    bool failed = false;
    try { skipped ? in.SkipInteger() : void(in.Int64()); } catch (const EngineError&) { failed = true; }
    CHECK(failed);
  }
}

// A footer that ends early at any byte is rejected, whatever the last value was.
void EndsAtEveryByte(const std::vector<std::byte>& file) {
  const auto length = FooterLength(file);
  for (uint32_t keep = 1; keep < length; ++keep) {
    std::vector<std::byte> cut(file.begin(), file.end() - 8 - (length - keep));
    cut.insert(cut.end(), file.end() - 8, file.end());
    std::memcpy(cut.data() + cut.size() - 8, &keep, 4);
    CHECK(Rejected(cut));
  }
}

// A footer has the name of a group once. If each leaf below kept a copy, this one of 1 MiB would take gigabytes.
void LongNamesAreNotCopiedForEachLeaf(const std::vector<std::byte>& file) {
  constexpr int kLeaves = 2000;
  auto footer = *Reference(file);
  footer.row_groups.clear();
  footer.column_orders.clear();
  footer.num_rows = 0;
  footer.schema.resize(1);
  footer.schema.front().__set_num_children(1);
  auto& group = footer.schema.emplace_back();
  group.__set_name(std::string(1 << 20, 'n'));
  group.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
  group.__set_num_children(kLeaves);
  for (int i = 0; i < kLeaves; ++i) {
    auto& leaf = footer.schema.emplace_back();
    leaf.__set_name("c" + std::to_string(i));
    leaf.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
    leaf.__set_type(format::Type::INT32);
  }
  const auto got = ReadMetadata(MemoryFile(WithFooter(file, footer, {1, 2, 3, 4})), {});
  CHECK(got.schema.fields.size() == 1 && got.schema.fields[0].type.fields().size() == kLeaves);
  CHECK(got.leaves.size() == 1 && got.leaves[0].size() == kLeaves);
  for (const auto& leaf : got.leaves[0]) CHECK(leaf.path.path.empty() && leaf.path.definition == 2);
}

// Threads may ask for entries of a column while another one keeps it. The memory of what is
// kept is counted once and given back.
void ColumnsOnDemand(const std::vector<std::byte>& file) {
  for (int round = 0; round < 50; ++round) {
    const auto ledger = std::make_shared<quixote::detail::MemoryLedger>();
    {
      const auto metadata = ReadMetadata(MemoryFile(file), {}, ledger);
      const auto before = ledger->stats().metadata_logical_bytes;
      CHECK(before >= metadata.footer_bytes);
      const auto width = metadata.schema.fields.size();
      std::vector<std::vector<int64_t>> seen(4);
      std::vector<std::thread> threads;
      for (auto& mine : seen)
        threads.emplace_back([&] {
          for (size_t c = 0; c < width; ++c) {
            if (&mine != &seen.front()) metadata.columns->Keep(c);
            for (const auto& group : metadata.groups) mine.push_back(group.Column(c).offset);
          }
        });
      for (auto& thread : threads) thread.join();
      for (const auto& mine : seen) CHECK(mine == seen.front());
      const auto kept = ledger->stats().metadata_logical_bytes;
      const auto ranges = width * metadata.groups.size() * sizeof(ColumnRange);
      CHECK(kept >= before + ranges && kept < before + 2 * ranges);
      for (size_t c = 0; c < width; ++c) metadata.columns->Keep(c);
      CHECK(ledger->stats().metadata_logical_bytes == kept);
    }
    CHECK(ledger->stats().metadata_logical_bytes == 0);
  }
}

// The size of its dictionaries says about how many values a column has: two bytes for each, or more.
void DictionariesTellTheNumberOfValues(const std::string& dir) {
  const auto path = (std::filesystem::path(dir) / "dictionaries.parquet").string();
  const Schema schema{{{"n", Type::Int64, false, {}}}, {}};
  std::vector<Cell> numbers;
  for (int64_t i = 0; i < 10'000; ++i) numbers.emplace_back(i * i * 7'919 % 1'000'000'007);  // They need more room than the dictionaries below.
  Session session(MakeTestRuntime({1, 1, 16 << 20}), 8 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {numbers})})), path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 1000, .page_rows = 1000});
  const auto file = ReadAll(path);
  const auto written = Reference(file);
  CHECK(written && written->row_groups.size() == 10);
  // Besides page counts, a footer lists the encodings of a chunk: here that of the numbers of entries, and maybe others.
  struct Chunk { int64_t bytes, least, greatest; int plain_pages = 0; bool says_pages = true; std::vector<format::Encoding::type> others = {format::Encoding::PLAIN}; int64_t unpacked = 0; };
  // What the scan believes if the chunks begin with dictionaries of these sizes.
  const auto most = [&](const std::function<Chunk(int64_t)>& chunk) {
    auto footer = *written;
    for (int64_t g = 0; g < 10; ++g) {
      const auto [bytes, least, greatest, plain_pages, says_pages, others, unpacked] = chunk(g);
      auto& column = footer.row_groups[static_cast<size_t>(g)].columns[0].meta_data;
      column.encodings = others;
      column.encodings.push_back(format::Encoding::RLE_DICTIONARY);
      if (unpacked) column.__set_total_uncompressed_size(unpacked);
      const auto begin = column.data_page_offset;
      column.__isset.dictionary_page_offset = column.__isset.encoding_stats = false;
      if (bytes) {
        column.__set_dictionary_page_offset(begin);
        column.__set_data_page_offset(begin + bytes);
      }
      if (says_pages) {
        std::vector<format::PageEncodingStats> pages(plain_pages ? 2 : 1);
        for (size_t i = 0; i < pages.size(); ++i) {
          pages[i].__set_page_type(format::PageType::DATA_PAGE);
          pages[i].__set_encoding(i ? format::Encoding::PLAIN : format::Encoding::RLE_DICTIONARY);
          pages[i].__set_count(1);
        }
        column.__set_encoding_stats(pages);
      }
      format::Statistics stats;
      stats.__set_null_count(0);
      stats.__set_min_value(std::string(reinterpret_cast<const char*>(&least), 8));
      stats.__set_max_value(std::string(reinterpret_cast<const char*>(&greatest), 8));
      column.__set_statistics(stats);
    }
    return MakeScan(std::make_shared<MemoryFile>(WithFooter(file, footer, {1, 2, 3, 4, 5, 7})), std::make_shared<quixote::detail::MemoryLedger>())->MostValues(0);
  };
  using Most = std::optional<double>;
  CHECK(most([](int64_t) { return Chunk{40, 1, 9}; }) == Most(20));
  // The groups have the same values, although some lack the least or the greatest one. The largest dictionary counts.
  CHECK(most([](int64_t g) { return Chunk{g == 4 ? 60 : 40, 1 + g % 3, 9 - g % 2}; }) == Most(30));
  // Each group has values of its own.
  CHECK(most([](int64_t g) { return Chunk{40, g * 10, g * 10 + 9}; }) == Most(200));
  // Many values, each with few rows. Or a writer has given up a dictionary, or there is none. Then there can be as many as rows.
  CHECK(most([](int64_t) { return Chunk{600, 1, 1'000'000}; }) == Most(10'000));
  CHECK(most([](int64_t g) { return Chunk{40, 1, 9, g == 9 ? 0 : 1}; }) == Most(10'000));
  CHECK(most([](int64_t) { return Chunk{0, 1, 9}; }) == Most(10'000));
  // Without page counts, the list of encodings can say it. PLAIN is the encoding of the dictionary itself, or of pages that do not use it.
  CHECK(most([](int64_t) { return Chunk{40, 1, 9, 0, false, {}}; }) == Most(20));
  CHECK(most([](int64_t) { return Chunk{40, 1, 9, 0, false, {format::Encoding::RLE}}; }) == Most(20));
  // Then each group can have as many more values as its pages have room for, at four bytes each.
  CHECK(most([](int64_t) { return Chunk{40, 1, 9, 0, false, {format::Encoding::PLAIN}, 440}; }) == Most(1200));
  CHECK(most([](int64_t) { return Chunk{40, 1, 9, 0, false, {format::Encoding::PLAIN}, 8040}; }) == Most(10'000));
  // Other encodings need less room for a value.
  CHECK(most([](int64_t) { return Chunk{40, 1, 9, 0, false, {format::Encoding::DELTA_BINARY_PACKED}, 440}; }) == Most(10'000));
}

// Bounds of the whole table and of the row groups that a predicate leaves. A row group
// without statistics spoils only the bounds it belongs to, and one of nulls spoils none.
void EstimatesPrunedGroups(const std::string& dir) {
  const auto path = (std::filesystem::path(dir) / "estimate.parquet").string();
  const Schema schema{{{"gap", Type::Int64, false, {}}, {"down", Type::Int64, false, {}},
                       {"sparse", Type::Int64, true, {}}, {"date", Type::Date32, false, {}}}, {}};
  std::vector<Cell> gap, down, sparse, date;
  for (int i = 0; i < 1000; ++i) {
    gap.emplace_back(i);
    down.emplace_back(500 - i);
    sparse.emplace_back(i >= 700 && i < 800 ? Cell{} : Cell{i * 3});
    date.emplace_back(i - 900);
  }
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {gap, down, sparse, date})})),
               path, {.row_group_rows = 100, .page_rows = 50});
  auto file = ReadAll(path);
  auto footer = Reference(file);
  CHECK(footer && footer->row_groups.size() == 10);
  const std::array<const std::vector<Cell>*, 4> values{&gap, &down, &sparse, &date};
  for (size_t g = 0; g < 10; ++g)
    for (size_t c = 0; c < 4; ++c) {
      format::Statistics stats;
      const auto first = (*values[c])[g * 100], last = (*values[c])[g * 100 + 99];
      stats.__set_null_count(first ? 0 : 100);
      if (first) {
        const auto [low, high] = std::minmax(*first, *last);
        const size_t width = c == 3 ? 4 : 8;
        stats.__set_min_value(std::string(reinterpret_cast<const char*>(&low), width));
        stats.__set_max_value(std::string(reinterpret_cast<const char*>(&high), width));
      }
      footer->row_groups[g].columns[c].meta_data.__set_statistics(stats);
    }
  footer->row_groups[2].columns[0].meta_data.__isset.statistics = false;
  file = WithFooter(file, *footer, {1, 2, 3, 4, 5, 7});
  const auto scan = MakeScan(std::make_shared<MemoryFile>(file), std::make_shared<quixote::detail::MemoryLedger>());

  using Bounds = std::optional<std::pair<int64_t, int64_t>>;
  // The rows with down <= literal are those from row 500 - literal on.
  const auto check = [&](std::optional<int64_t> literal, size_t groups, const std::vector<Bounds>& surviving) {
    std::vector<std::shared_ptr<const quixote::detail::BoundExpr>> predicates;
    if (literal) {
      using quixote::detail::BoundExpr;
      using quixote::detail::Op;
      auto column = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false});
      column->column = 1;
      auto value = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, Type::Int64, false});
      value->value = *literal;
      auto compare = std::make_shared<BoundExpr>(BoundExpr{Op::LessEqual, Type::Boolean, false});
      compare->left = column;
      compare->right = value;
      predicates.push_back(compare);
    }
    const auto got = scan->EstimateScan(predicates, std::vector<bool>(4, true));
    CHECK(got && got->total_rows == 1000 && got->total_groups == 10);
    CHECK(got->surviving_groups == groups && got->surviving_rows == groups * 100);
    const std::vector<Bounds> total{{}, {{-499, 500}}, {{0, 2997}}, {{-900, 99}}};
    for (size_t c = 0; c < total.size(); ++c) {
      const auto& column = got->columns[c];
      CHECK((column.has_total_bounds ? Bounds({column.total_min_int, column.total_max_int}) : Bounds()) == total[c]);
      CHECK((column.has_int_bounds ? Bounds({column.min_int, column.max_int}) : Bounds()) == surviving[c]);
      CHECK(column.null_count == (literal && groups && c == 1 ? 0 : -1));
    }
    // A sample of every second row group stands for all of them.
    const auto sample = scan->EstimateScan(predicates, std::vector<bool>(4, true), 5);
    CHECK(sample->total_rows == 1000 && sample->total_groups == 10 && sample->surviving_groups % 2 == 0);
    CHECK(sample->surviving_rows == sample->surviving_groups * 100 && sample->surviving_groups + 1 >= groups && sample->surviving_groups <= groups + 1);
    // Leaving a column out changes nothing about the others.
    for (size_t left_out = 0; left_out < total.size(); ++left_out) {
      std::vector<bool> wanted(total.size(), true);
      wanted[left_out] = false;
      const auto fewer = scan->EstimateScan(predicates, wanted);
      CHECK(fewer->total_rows == got->total_rows && fewer->surviving_rows == got->surviving_rows);
      for (size_t c = 0; c < total.size(); ++c) {
        const auto &column = fewer->columns[c], &all = got->columns[c];
        CHECK(column.has_total_bounds == (all.has_total_bounds && c != left_out));
        CHECK(column.has_int_bounds == (all.has_int_bounds && c != left_out));
        if (column.has_total_bounds) CHECK(column.total_min_int == all.total_min_int && column.total_max_int == all.total_max_int);
        if (column.has_int_bounds) CHECK(column.min_int == all.min_int && column.max_int == all.max_int);
      }
    }
  };
  check({}, 10, {{}, {{-499, 500}}, {{0, 2997}}, {{-900, 99}}});
  check(300, 8, {{}, {{-499, 300}}, {{600, 2997}}, {{-700, 99}}});
  check(200, 7, {{{300, 999}}, {{-499, 200}}, {{900, 2997}}, {{-600, 99}}});
  check(-200, 3, {{{700, 999}}, {{-499, -200}}, {{2400, 2997}}, {{-200, 99}}});
  check(-500, 0, {{}, {}, {}, {}});
}

// What the footers say together settles a condition that excludes no row group, and the others are tested in each. Both give the
// same row groups as a test of all conditions in each. The values of `spread` are everywhere in the table but in the sixth row
// group, and those of `sorted` have a place. One row group has no value of `some`, and one has nothing else than `same`.
void TheFootersTogetherDecideAsEach(const std::string& dir) {
  const auto path = (std::filesystem::path(dir) / "together.parquet").string();
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  WriteParquet(session.Sql("SELECT CASE WHEN i // 20 = 5 THEN 7 + i % 2 ELSE i * 7 % 20 END AS spread, i AS sorted, "
                           "CASE WHEN i // 20 <> 3 AND i % 3 > 0 THEN i * 7 % 20 END AS some, "
                           "CASE WHEN i // 20 = 8 THEN 0.5 ELSE (i * 7 % 20)::DOUBLE END AS real, "
                           "CASE WHEN i // 20 = 9 THEN CASE WHEN i % 2 = 0 THEN 'NaN'::DOUBLE END ELSE (i * 7 % 20)::DOUBLE END AS gaps, "
                           "CASE WHEN i // 20 = 4 THEN 'same' ELSE 'text ' || (i * 7 % 20) END AS text, "
                           "DATE '2026-01-01' + (i * 7 % 20)::INTEGER AS day, ((i * 7 % 20) / 10)::DECIMAL(20, 1) AS price FROM range(240) AS r(i)"),
               path, {.row_group_rows = 20, .page_rows = 20});
  RegisterParquet(session, "t", path);
  const auto file = ReadMetadata(MemoryFile(ReadAll(path)), {});
  CHECK(file.groups.size() == 12);
  for (const auto& [condition, left] : std::vector<std::pair<std::string, size_t>>{
           {"spread = 3", 11}, {"spread = 7", 12}, {"spread <> 7", 12}, {"spread < 7", 11}, {"spread BETWEEN 9 AND 30", 11},
           {"spread IN (2, 8)", 12}, {"spread > 19", 0},
           {"sorted = 77", 1}, {"sorted < 50", 3}, {"sorted >= 0", 12}, {"sorted < 50 AND spread = 3", 3}, {"sorted < 50 OR spread = 3", 11},
           {"some IS NULL", 12}, {"some IS NOT NULL", 11}, {"some < 100", 11}, {"spread IS NULL", 0}, {"spread IS NOT NULL", 12},
           {"real > 0.5", 11}, {"real = 0.5", 12}, {"real < 0.0", 0},
           {"gaps < 100.0", 11}, {"gaps > 5.0", 12}, {"substr(text, 1, 4) = 'text'", 11},
           {"text = 'text 11'", 11}, {"text LIKE 'text%'", 11}, {"text NOT LIKE 'same%'", 11}, {"text <> 'same'", 11},
           {"day < DATE '2026-01-05'", 12}, {"day = DATE '2025-12-31'", 0}, {"price >= 1.9", 12}, {"price > 1.9", 0}}) {
    const auto query = session.Sql("SELECT count(*) AS n FROM t WHERE " + condition);
    const auto& data = quixote::detail::QueryAccess::Data(query);
    const auto& bottom = [&]() -> const auto& {
      const auto* stage = data.Plan().get();
      while (stage->upstream) stage = stage->upstream.get();
      return *stage;
    }();
    CHECK(!bottom.predicates.empty());
    const auto& scan = *data.input->scan;
    std::vector<size_t> columns;
    for (const auto& field : scan.schema().fields)
      columns.push_back(static_cast<size_t>(std::ranges::find(file.schema.fields, field.name, &Field::name) - file.schema.fields.begin()));
    const auto each = std::ranges::count_if(file.groups, [&](const auto& group) { return MayMatch(file, group, columns, bottom.predicates); });
    const auto got = scan.EstimateScan(bottom.predicates, std::vector<bool>(columns.size()));
    if (got->surviving_groups != static_cast<size_t>(each) || got->surviving_groups != left)
      throw std::runtime_error(condition + ": " + std::to_string(got->surviving_groups) + " row groups, and " + std::to_string(each) +
                               " by a look at each");
  }
}

// A condition can keep every second row group, as if each file had two of them in the order of time. A sample sees both kinds, however far
// apart its places are: 466 row groups here for the first one.
void ASampleSeesAlternatingGroups(const std::string& dir) {
  const auto path = (std::filesystem::path(dir) / "alternating.parquet").string();
  constexpr int kGroups = 7456;
  std::vector<Cell> half;
  for (int i = 0; i < kGroups; ++i) half.emplace_back(i % 2);
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  const Schema schema{{{"half", Type::Int64, false, {}}}, {}};
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {half})})), path, {.row_group_rows = 1, .page_rows = 1});
  const auto scan = MakeScan(std::make_shared<MemoryFile>(ReadAll(path)), std::make_shared<quixote::detail::MemoryLedger>());
  using quixote::detail::BoundExpr;
  using quixote::detail::Op;
  const auto column = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, false});
  for (const int64_t kind : {0, 1}) {
    const auto value = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, Type::Int64, false});
    value->value = kind;
    const auto equal = std::make_shared<BoundExpr>(BoundExpr{Op::Equal, Type::Boolean, false});
    equal->left = column;
    equal->right = value;
    const std::vector<std::shared_ptr<const BoundExpr>> predicates{equal};
    CHECK(scan->EstimateScan(predicates, {false})->surviving_rows == kGroups / 2);
    for (const size_t most : {16, 32, 64, 128, 256}) {
      const auto rows = scan->EstimateScan(predicates, {false}, most)->surviving_rows;
      CHECK(rows > kGroups * 0.3 && rows < kGroups * 0.7);
    }
  }
}

std::vector<std::byte> ManyGroups(const std::string& dir) {
  const auto path = (std::filesystem::path(dir) / "groups.parquet").string();
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}, {"w", Type::Int64, true, {}}}, {}};
  std::vector<Cell> keys, values, sparse;
  for (int i = 0; i < 2000; ++i) {
    keys.emplace_back(i % 7 == 0 ? Cell{} : Cell{i});
    values.emplace_back(1000 - i);
    sparse.emplace_back(i >= 256 && i < 512 ? Cell{} : Cell{i * 3});
  }
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, values, sparse})})),
               path, {.row_group_rows = 128, .page_rows = 16});
  return ReadAll(path);
}
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  const auto scratch = MakeTestDirectory("quixote-footer");
  const auto groups = ManyGroups(scratch.string());
  RUN(EstimatesPrunedGroups(scratch.string()));
  RUN(TheFootersTogetherDecideAsEach(scratch.string()));
  RUN(ASampleSeesAlternatingGroups(scratch.string()));
  RUN(DictionariesTellTheNumberOfValues(scratch.string()));
  std::filesystem::remove_all(scratch);
  const auto reference = Reference(groups);
  CHECK(reference && reference->row_groups.size() == 16);
  // The generated file and the fixtures listed as readable must decode and
  // agree with the generated reader. Which files those are comes from
  // cases.txt, not from whether the reader under test accepts them.
  RUN(IntegersOfEveryLength());
  RUN(EveryCheckIsMade());
  RUN(MatchesGeneratedReader(groups));
  RUN(EndsAtEveryByte(groups));
  RUN(ColumnsOnDemand(groups));
  RUN(StatisticsThatLookLikeRowGroups(groups));
  RUN(CountEndsTheList(groups));
  RUN(DataSets(groups));
  RUN(PiecesAreOfUse(groups));
  RUN(WrongGuessesEndSoon(groups));
  RUN(OddFilesCostLittle(groups));
  RUN(WritersTakeTurns(groups));
  RUN(OffsetsCanBeAnything(groups));
  RUN(FieldOrderDoesNotChangeTheResult(groups));
  RUN(ColumnCountMustFitTheSchema(groups));
  RUN(LongNamesAreNotCopiedForEachLeaf(groups));
  std::vector<std::vector<std::byte>> files{groups};
  std::ifstream cases(std::filesystem::path(argv[1]) / "cases.txt");
  std::string name, kind;
  size_t readable = 0;
  while (cases >> name >> kind) {
    auto bytes = ReadAll((std::filesystem::path(argv[1]) / (name + ".parquet")).string());
    CHECK(kind == "values" || kind == "invalid");
    if (kind == "values") {
      RUN(MatchesGeneratedReader(bytes));
      if (name.starts_with("polars")) RUN(PiecesAreOfUse(bytes));
      ++readable;
    }
    files.push_back(std::move(bytes));
  }
  CHECK(readable >= 8 && files.size() > readable + 1);
  int accepted = 0, rejected = 0;
  std::mt19937 random(20261204);
  for (const auto& bytes : files) RUN(SurvivesDamage(bytes, random, 300, accepted, rejected));
  CHECK(accepted > 500 && rejected > 500);
  std::cout << "footers=" << files.size() << " accepted=" << accepted << " rejected=" << rejected << "\n";
  return 0;
}
