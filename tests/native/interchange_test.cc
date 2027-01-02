// SPDX-License-Identifier: MIT
#include "quixote/interchange.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "array_fixture.h"
#include "interchange/internal.h"
#include "interchange/table_scan.h"
#include "pipeline.h"
#include "query.h"
#include "sql/catalog.h"
#include "string_ops_view.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "c_producer.h"
#include "failing_new.h"
#include <array>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <functional>
#include <iostream>
#include <latch>
#include <thread>
#include <string>
#include <utility>
#include <numeric>
#include <vector>

using namespace quixote;

void ImportAndExport() {
  auto counts = std::make_shared<CCounts>();
  ArrowSchema schema{};
  ArrowArray array{};
  ProduceSchema(&schema, counts); ProduceArray(&array, counts);
  const auto* original_values = array.children[0]->buffers[1];
  {
    auto batch = ImportArray(&schema, &array);
    CHECK(!schema.release && !array.release);
    CHECK(batch.schema().metadata == (Metadata{{"k", "v"}}));
    CHECK(batch.schema().fields[0].metadata == (Metadata{{"k", "v"}}));
    auto table = Table::FromBatches(batch.schema(), {batch});
    CHECK(Values(table, 0) == (std::vector<Cell>{22, {}}));
    CHECK(Values(table, 1) == (std::vector<Cell>{1, {}}));
    ArrowSchema out_schema{}; ArrowArray out{};
    ExportArray(batch, &out_schema, &out);
    CHECK(out.children[0]->buffers[1] == original_values);
    CHECK(out.children[0]->offset == 2 && out.children[1]->offset == 7);
    out_schema.release(&out_schema);
    out.release(&out);
    CHECK(counts->arrays == 0);
  }
  CHECK(counts->arrays == 1 && counts->schemas == 1);
}

template <class Offset>
void StringSlices(bool binary) {
  const uint8_t validity[] = {0b1011};
  Offset offsets[] = {0, 4, 4, 4, 6};
  const char bytes[] = "skipxy";
  alignas(Offset) std::byte storage[sizeof(offsets) + 1];
  const void* buffers[] = {validity, storage + 1, bytes};
  const char* format = sizeof(Offset) == 8 ? (binary ? "Z" : "U") : (binary ? "z" : "u");
  ArrowSchema schema{format, "s", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray array{3, 1, 1, 3, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  {
    const Offset ends[] = {3, 6};
    const void* empty_buffers[] = {nullptr, ends, bytes};
    auto empty_schema = schema;
    auto empty = array;
    empty.length = empty.null_count = 0;
    empty.offset = 1;
    empty.buffers = empty_buffers;
    auto batch = ImportArray(&empty_schema, &empty);
    CHECK(batch.num_rows() == 0);
    ArrowSchema result_schema{};
    ArrowArray result{};
    ExportArray(batch, &result_schema, &result);
    const auto& child = *result.children[0];
    CHECK(child.length == 0 && child.offset == 0);
    Offset first;
    std::memcpy(&first, child.buffers[1], sizeof(first));
    CHECK(first == 0);
    result_schema.release(&result_schema);
    result.release(&result);
  }
  offsets[2] = 2;
  std::memcpy(storage + 1, offsets, sizeof(offsets));
  bool rejected = false;
  try { ImportArray(&schema,&array); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  CHECK(rejected && schema.release && array.release);
  offsets[2] = 4;
  std::memcpy(storage + 1, offsets, sizeof(offsets));
  auto batch = ImportArray(&schema,&array);
  const Type type = sizeof(Offset) == 8 ? (binary ? Type::LargeBinary() : Type::LargeUtf8())
                                        : (binary ? Type::Binary() : Type::Utf8);
  CHECK(batch.schema().fields[0].type == type);
  ArrowSchema out_schema{}; ArrowArray out{};
  ExportArray(batch,&out_schema,&out);
  CHECK(std::strcmp(out_schema.children[0]->format, format) == 0);
  CHECK(out.children[0]->offset == 1 && out.children[0]->n_buffers == 3);
  for (int i = 0; i < 3; ++i) CHECK(out.children[0]->buffers[i] == buffers[i]);
  auto runtime = Runtime::Make({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  auto input = session.FromTable(Table::FromBatches(batch.schema(), {batch}));
  auto grouped = input.GroupBy({Col("s")}, {CountRows().Alias("n")}).Sort({{"s"}}).Collect();
  CHECK(Values(grouped, 1) == (std::vector<Cell>{1, 1, 1}));
  auto filtered = input.Filter(Col("s").Greater(binary ? LitBinary("") : LitUtf8(""))).Select({
      Lit(int64_t{7}).Cast(Type::Int32).Negate().Cast(Type::Float64).Divide(Lit(2.)).Avg().Alias("a")}).Collect();
  ArrowSchema numeric_schema{}; ArrowArray numeric{};
  ExportArray(filtered.batches().front(), &numeric_schema, &numeric);
  CHECK(std::strcmp(numeric_schema.children[0]->format, "g") == 0);
  double average;
  std::memcpy(&average, numeric.children[0]->buffers[1], sizeof(average));
  CHECK(average == -3.5);
  numeric_schema.release(&numeric_schema);
  numeric.release(&numeric);
  out_schema.release(&out_schema);
  out.release(&out);
}

void TimestampArrays() {
  const int64_t micros[] = {123, -1, 0};
  const void* buffers[] = {nullptr, micros};
  for (const bool utc : {false, true}) {
    const char* format = utc ? "tsu:UTC" : "tsu:";
    ArrowSchema schema{format, "t", nullptr, 0, 0, nullptr, nullptr,
      [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
    ArrowArray array{2, 0, 1, 2, 0, buffers, nullptr, nullptr,
      [](ArrowArray* a) { a->release = nullptr; }, nullptr};
    auto batch = ImportArray(&schema, &array);
    CHECK(batch.schema().fields[0].type == (utc ? Type::TimestampUtc() : Type::TimestampUs()));
    ArrowSchema out_schema{}; ArrowArray out{};
    ExportArray(batch, &out_schema, &out);
    CHECK(std::strcmp(out_schema.children[0]->format, format) == 0);
    CHECK(out.children[0]->offset == 1 && out.children[0]->buffers[1] == micros);
    out_schema.release(&out_schema);
    out.release(&out);
  }
}

void DateArrays() {
  int32_t values[]{17, INT32_MIN, -1, 0, 8766, INT32_MAX};
  const void* buffers[]{nullptr, values};
  ArrowSchema schema{"tdD", "day", nullptr, 0, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray array{5, 0, 1, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  auto input = ImportArray(&schema, &array);
  CHECK(input.schema().fields[0].type == Type::Date32);
  CHECK(Values(Table::FromBatches(input.schema(), {input})) ==
        (std::vector<Cell>{INT32_MIN, -1, 0, 8766, INT32_MAX}));
  ArrowSchema exported_schema{}; ArrowArray exported{};
  ExportArray(input, &exported_schema, &exported);
  CHECK(std::strcmp(exported_schema.children[0]->format, "tdD") == 0);
  CHECK(exported.children[0]->offset == 1 && exported.children[0]->buffers[1] == values);
  auto roundtrip = ImportArray(&exported_schema, &exported);
  CHECK(Values(Table::FromBatches(roundtrip.schema(), {roundtrip})) ==
        (std::vector<Cell>{INT32_MIN, -1, 0, 8766, INT32_MAX}));

  int64_t millis[]{123, -1, 0, 86400001};
  const void* ms_buffers[]{nullptr, millis};
  ArrowSchema ms_schema{"tdm", "day", nullptr, 0, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray ms_array{3, 0, 1, 2, 0, ms_buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  auto ms_batch = ImportArray(&ms_schema, &ms_array);
  ExportArray(ms_batch, &exported_schema, &exported);
  CHECK(std::strcmp(exported_schema.children[0]->format, "tdm") == 0);
  CHECK(exported.children[0]->offset == 1 && exported.children[0]->buffers[1] == millis);
  exported_schema.release(&exported_schema); exported.release(&exported);

  for (const bool date64 : {false, true}) {
    ArrowSchema bad_schema{date64 ? "tdm" : "tdD", "day", nullptr, 0, 0, nullptr, nullptr,
      [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
    ArrowArray bad_array{2, 0, INT64_MAX / 32, 2, 0, buffers, nullptr, nullptr,
      [](ArrowArray* a) { a->release = nullptr; }, nullptr};
    bool rejected = false;
    try { (void)ImportArray(&bad_schema, &bad_array); }
    catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid;
    }
    CHECK(rejected && bad_schema.release && bad_array.release);
    bad_schema.release(&bad_schema); bad_array.release(&bad_array);
  }
}

void RejectedOwnership() {
  for (int scenario = 0; scenario < 9; ++scenario) {
    auto counts = std::make_shared<CCounts>();
    ArrowSchema schema{}; ArrowArray array{};
    ProduceSchema(&schema, counts); ProduceArray(&array, counts);
    switch (scenario) {
      case 0: array.n_buffers = 3; break;
      case 1: schema.children[0]->format = "+s"; break;
      case 2: schema.children[0]->dictionary = schema.children[1]; break;
      case 3: schema.children[0]->flags = 0; break; // Null at selected row 1.
      case 4: array.children[0]->offset = INT64_MAX; break;
      case 5: array.children[0]->buffers = nullptr; break;
      case 7: array.children[0]->offset = INT64_MAX / 64; break;
      case 8: array.children[1]->offset = INT64_MAX - 4; break;
      case 6: schema.children[0]->metadata =
        "\x01\0\0\0\x14\0\0\0" "ARROW:extension:name" "\x01\0\0\0" "v"; break;
    }
    bool rejected = false;
    try { (void)ImportArray(&schema, &array); }
    catch (const EngineError&) { rejected = true; }
    CHECK(rejected);
    CHECK(schema.release && array.release);
    CHECK(counts->arrays == 0 && counts->schemas == 0);
    schema.release(&schema); array.release(&array);
    CHECK(counts->arrays == 1 && counts->schemas == 1);
  }
}

void ReplayEmptyLargeStream() {
  auto runtime = Runtime::Make({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  for (const char* format : {"U", "Z"}) {
    struct Producer { const char* format; int batch = 0; } producer{format};
    ArrowArrayStream stream{
      [](ArrowArrayStream* s, ArrowSchema* out) {
        *out = {static_cast<Producer*>(s->private_data)->format, "v", nullptr, 0, 0, nullptr, nullptr,
                [](ArrowSchema* p) { p->release = nullptr; }, nullptr};
        return 0;
      },
      [](ArrowArrayStream* s, ArrowArray* out) {
        static const int64_t offsets[]{0, 3};
        static const void* empty[]{nullptr, nullptr, nullptr};
        static const void* populated[]{nullptr, offsets, "abc"};
        const auto batch = static_cast<Producer*>(s->private_data)->batch++;
        *out = {};
        if (batch < 2)
          *out = {batch, 0, 0, 3, 0, batch ? populated : empty, nullptr, nullptr,
                  [](ArrowArray* a) { a->release = nullptr; }, nullptr};
        return 0;
      },
      nullptr, [](ArrowArrayStream* s) { s->release = nullptr; }, &producer};
    auto q = session.FromSource(ImportStream(&stream));
    auto table = q.UnionAll(q).Collect();
    CHECK(table.schema().fields[0].type == (format[0] == 'U' ? Type::LargeUtf8() : Type::LargeBinary()));
    auto lengths = session.FromTable(table).Select({Col("v").ByteLength()}).Collect();
    CHECK(Values(lengths) == (std::vector<Cell>{3, 3}));
  }
}

void Streams() {
  auto counts = std::make_shared<CCounts>();
  ArrowArrayStream input{}; ProduceStream(&input, counts);
  auto source = ImportStream(&input);
  CHECK(!input.release && counts->pulls == 0);
  auto runtime = Runtime::Make({1, 1, 65536}); Session session(runtime, 32768);
  auto query = session.FromSource(source).Select({Col("x").Add(Lit(int64_t{1})).Alias("z")});
  CHECK(counts->pulls == 0);
  ArrowArrayStream stream{}; ExportStream(query.Stream(), &stream);
  ArrowSchema schema{}; CHECK(stream.get_schema(&stream, &schema) == 0);
  CHECK(std::strcmp(schema.children[0]->name, "z") == 0);
  ArrowArray first{}, second{}, end{};
  const auto status = stream.get_next(&stream, &first);
  if (status) std::cerr << stream.get_last_error(&stream) << '\n';
  CHECK(status == 0 && first.release);
  CHECK(stream.get_next(&stream, &second) == 0 && second.release);
  CHECK(stream.get_next(&stream, &end) == 0 && !end.release);
  CHECK(counts->streams == 1 && counts->pulls == 3);
  stream.release(&stream); runtime->Close();
  int64_t value;
  std::memcpy(&value, first.children[0]->buffers[1], 8); CHECK(value == 23);
  CHECK((static_cast<const unsigned char*>(first.children[0]->buffers[0])[0] & 2) == 0);
  schema.release(&schema); first.release(&first); second.release(&second);
  CHECK(counts->arrays == 2);
}

// A stream of batches that the caller keeps, for one read at a time.
struct LentStream {
  ArrowSchema* schema;
  std::vector<ArrowArray*> arrays;
  std::function<void()> at_end{};  // Called instead of giving another array.
  size_t next = 0;
  ArrowArrayStream Open() {
    next = 0;
    return {[](ArrowArrayStream* s, ArrowSchema* out) { *out = *static_cast<LentStream*>(s->private_data)->schema; return 0; },
            [](ArrowArrayStream* s, ArrowArray* out) {
              auto& self = *static_cast<LentStream*>(s->private_data);
              *out = {};
              if (self.next < self.arrays.size()) *out = *self.arrays[self.next++];
              else if (self.at_end) self.at_end();
              return 0;
            },
            [](ArrowArrayStream*) -> const char* { return nullptr; }, [](ArrowArrayStream* s) { s->release = nullptr; }, this};
  }
};

// The two batches share the offsets and bytes of a dictionary. The third starts one entry later.
// Even at odd addresses, grouping can borrow the numbers and the strings for the lifetime of the batch.
void ArrowGroupKeys() {
  using namespace quixote::detail;
  const auto free_schema = [](ArrowSchema* s) { s->release = nullptr; };
  const auto free_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema text{"u", "", nullptr, 0, 0, nullptr, nullptr, free_schema, nullptr};
  ArrowSchema key{"i", "key", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &text, free_schema, nullptr};
  ArrowSchema* fields[] = {&key};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr, free_schema, nullptr};
  const int32_t offsets[] = {0, 1, 3, 6}, codes[] = {9, 9, 1, -1, 0};
  alignas(int32_t) std::byte ends[sizeof(offsets) + 1], numbers[sizeof(codes) + 1];
  std::memcpy(ends + 1, offsets, sizeof(offsets));
  std::memcpy(numbers + 1, codes, sizeof(codes));
  const uint8_t valid = 0b10111;
  const void *strings[] = {nullptr, ends + 1, "abbccc"}, *indices[] = {&valid, numbers + 1}, *root[] = {nullptr};
  ArrowArray entries{2, 0, 0, 3, 0, strings, nullptr, nullptr, free_array, nullptr};
  ArrowArray column{4, 1, 1, 2, 0, indices, nullptr, &entries, free_array, nullptr};
  ArrowArray* children[] = {&column};
  ArrowArray rows{3, 0, 1, 1, 1, root, children, nullptr, free_array, nullptr};
  auto later_entries = entries, later_column = column, later = rows;
  later_entries.offset = 1;
  later_column.dictionary = &later_entries;
  ArrowArray* changed[] = {&later_column};
  later.children = changed;
  // Counts the releases of each batch.
  std::array<int, 3> released{};
  std::array<ArrowArray, 3> counted{rows, rows, later};
  for (size_t i = 0; i < counted.size(); ++i) {
    counted[i].private_data = &released[i];
    counted[i].release = [](ArrowArray* a) { ++*static_cast<int*>(a->private_data); a->release = nullptr; };
  }
  LentStream stream{&schema, {&counted[0], &counted[1], &counted[2]}};
  auto input = stream.Open();
  auto source = ImportStream(&input);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  SourceKey wanted{0};
  const auto next = [&] {
    SourceRead read{budget, std::span(&wanted, 1)};
    auto batch = dynamic_cast<QueryReads&>(*source).NextForQuery(read);
    CHECK(batch && read.bound && batch->num_rows() == 3);
    return *batch;
  };
  std::optional<Batch> first = next(), second = next();
  const auto& a = Columns(*first)[0];
  CHECK(Dictionary(a) && a.children == Columns(*second)[0].children);
  CHECK(a.values.data() + a.offset * 4 == numbers + 1 + 2 * 4);
  CHECK(Dictionary(a)->offsets.data() == ends + 1);
  std::optional<Batch> third = next();
  const auto& b = Columns(*third)[0];
  CHECK(Dictionary(b) && b.children != a.children);
  CHECK(!source->Next());
  source.reset();
  const StringColumnView before(a), after(b);
  CHECK(before.Get(0) == "bb" && !before.Get(1) && before.Get(2) == "a");
  CHECK(after.Get(0) == "ccc" && !after.Get(1) && after.Get(2) == "bb");
  ArrowSchema out_schema{};
  ArrowArray out{};
  bool rejected = false;
  try { ExportArray(*first, &out_schema, &out); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Internal; }
  CHECK(rejected && !out_schema.release && !out.release);
  // The second batch still reads the dictionary of the first. The reader keeps that of the last one.
  CHECK(released == (std::array{0, 0, 0}));
  first.reset();
  CHECK(released == (std::array{0, 0, 0}));
  second.reset();
  CHECK(released == (std::array{1, 1, 0}));
  third.reset();
  CHECK(released == (std::array{1, 1, 0}));
  wanted = {0};
  CHECK(released == (std::array{1, 1, 1}));

  // An unreferenced descending offset in the dictionary is ignored, while a referenced one fails.
  const int32_t broken_offsets[] = {0, 1, 5, 2, 6}, ok_codes[] = {0}, bad_codes[] = {2};
  const void *broken_strings[] = {nullptr, broken_offsets, "abcdef"}, *ok_idx[] = {nullptr, ok_codes},
             *bad_idx[] = {nullptr, bad_codes};
  ArrowArray broken_entries{4, 0, 0, 3, 0, broken_strings, nullptr, nullptr, free_array, nullptr};
  ArrowArray ok_col{1, 0, 0, 2, 0, ok_idx, nullptr, &broken_entries, free_array, nullptr};
  ArrowArray bad_col{1, 0, 0, 2, 0, bad_idx, nullptr, &broken_entries, free_array, nullptr};
  ArrowArray *ok_children[] = {&ok_col}, *bad_children[] = {&bad_col};
  ArrowArray ok_rows{1, 0, 0, 1, 1, root, ok_children, nullptr, free_array, nullptr};
  ArrowArray bad_rows{1, 0, 0, 1, 1, root, bad_children, nullptr, free_array, nullptr};
  LentStream broken_stream{&schema, {&ok_rows, &bad_rows}};
  auto broken_in = broken_stream.Open();
  auto broken_src = ImportStream(&broken_in);
  SourceKey broken_key{0};
  {
    SourceRead read{budget, std::span(&broken_key, 1)};
    auto batch = dynamic_cast<QueryReads&>(*broken_src).NextForQuery(read);
    CHECK(batch && read.bound && StringColumnView(Columns(*batch)[0]).Get(0) == "a");
  }
  bool bad_offset = false;
  try {
    SourceRead read{budget, std::span(&broken_key, 1)};
    (void)dynamic_cast<QueryReads&>(*broken_src).NextForQuery(read);
  } catch (const EngineError& error) { bad_offset = error.code() == ErrorCode::Invalid; }
  CHECK(bad_offset);

  // Empty-string-only dictionaries with a non-null data pointer still share across batches.
  const int32_t empty_offsets[] = {0, 0, 0};
  const void *empty_strings[] = {nullptr, empty_offsets, ""};
  ArrowArray empty_entries{2, 0, 0, 3, 0, empty_strings, nullptr, nullptr, free_array, nullptr};
  ArrowArray empty_col{1, 0, 0, 2, 0, ok_idx, nullptr, &empty_entries, free_array, nullptr};
  ArrowArray* empty_children[] = {&empty_col};
  ArrowArray empty_rows{1, 0, 0, 1, 1, root, empty_children, nullptr, free_array, nullptr};
  LentStream empty_stream{&schema, {&empty_rows, &empty_rows}};
  auto empty_in = empty_stream.Open();
  auto empty_src = ImportStream(&empty_in);
  SourceKey empty_key{0};
  SourceRead empty_r1{budget, std::span(&empty_key, 1)}, empty_r2{budget, std::span(&empty_key, 1)};
  const auto e1 = dynamic_cast<QueryReads&>(*empty_src).NextForQuery(empty_r1);
  const auto e2 = dynamic_cast<QueryReads&>(*empty_src).NextForQuery(empty_r2);
  CHECK(e1 && e2 && Columns(*e1)[0].children == Columns(*e2)[0].children);
  CHECK(StringColumnView(Columns(*e1)[0]).Get(0) == "");

  // Non-nullable dictionary keys (when neither field nor dictionary is nullable) reject nulls in either place.
  ArrowSchema req_key{"i", "key", nullptr, 0, 0, nullptr, &text, free_schema, nullptr};
  ArrowSchema* req_fields[] = {&req_key};
  ArrowSchema req_schema{"+s", "", nullptr, 0, 1, req_fields, nullptr, free_schema, nullptr};
  const uint8_t one_null = 0b01;
  const int32_t two_codes[] = {0, 1};
  const void *null_idx_bufs[] = {&one_null, two_codes}, *all_idx_bufs[] = {nullptr, two_codes};
  const void *null_dict_bufs[] = {&one_null, offsets, "abbccc"};
  ArrowArray null_dict_entries{2, 1, 0, 3, 0, null_dict_bufs, nullptr, nullptr, free_array, nullptr};
  ArrowArray null_idx_col{2, 1, 0, 2, 0, null_idx_bufs, nullptr, &entries, free_array, nullptr};
  ArrowArray null_val_col{2, 0, 0, 2, 0, all_idx_bufs, nullptr, &null_dict_entries, free_array, nullptr};
  ArrowArray *null_idx_ch[] = {&null_idx_col}, *null_val_ch[] = {&null_val_col};
  ArrowArray null_idx_rows{2, 0, 0, 1, 1, root, null_idx_ch, nullptr, free_array, nullptr};
  ArrowArray null_val_rows{2, 0, 0, 1, 1, root, null_val_ch, nullptr, free_array, nullptr};
  for (ArrowArray* bad_batch : {&null_idx_rows, &null_val_rows}) {
    LentStream req_stream{&req_schema, {bad_batch}};
    auto req_in = req_stream.Open();
    auto req_src = ImportStream(&req_in);
    SourceKey req_k{0};
    bool threw = false;
    try {
      SourceRead read{budget, std::span(&req_k, 1)};
      (void)dynamic_cast<QueryReads&>(*req_src).NextForQuery(read);
    } catch (const EngineError& error) { threw = error.code() == ErrorCode::Invalid; }
    CHECK(threw);
  }

  // End-to-end filtered grouping over the shared-and-changed dictionary stream.
  LentStream query_stream{&schema, {&rows, &rows, &later}};
  auto query_in = query_stream.Open();
  const auto runtime = MakeTestRuntime({2, 1, 1 << 24});
  Session session(runtime, 1 << 22);
  const auto grouped = session.FromSource(ImportStream(&query_in))
                           .Filter(Col("key").NotEqual(Lit("a")))
                           .GroupBy({Col("key")}, {CountRows().Alias("n")})
                           .Sort({{"key"}})
                           .Collect();
  std::vector<std::string> group_keys;
  for (const auto& batch : grouped.batches()) {
    const StringColumnView col(Columns(batch)[0]);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto value = col.Get(r);
      CHECK(value.has_value());
      group_keys.emplace_back(*value);
    }
  }
  CHECK(group_keys == (std::vector<std::string>{"bb", "ccc"}));
  CHECK(Values(grouped, 1) == (std::vector<Cell>{int64_t{3}, int64_t{1}}));
}

// A dictionary takes work for each of its entries, so it is only used once enough rows have come with it.
void LargeDictionariesNeedRows() {
  using namespace quixote::detail;
  const auto free_schema = [](ArrowSchema* s) { s->release = nullptr; };
  const auto free_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema text{"u", "", nullptr, 0, 0, nullptr, nullptr, free_schema, nullptr};
  ArrowSchema key{"i", "key", nullptr, 0, 0, nullptr, &text, free_schema, nullptr};
  ArrowSchema* fields[] = {&key};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr, free_schema, nullptr};
  constexpr int kEntries = 100;  // 32 of them for each row, so three rows.
  std::array<int32_t, kEntries + 1> offsets, other_offsets;
  std::iota(offsets.begin(), offsets.end(), 0);
  other_offsets = offsets;
  const std::string bytes(kEntries, 'x');
  const int32_t code = 7;
  const void *root[] = {nullptr}, *numbers[] = {nullptr, &code};
  const void *strings[] = {nullptr, offsets.data(), bytes.data()}, *other_strings[] = {nullptr, other_offsets.data(), bytes.data()};
  ArrowArray entries{kEntries, 0, 0, 3, 0, strings, nullptr, nullptr, free_array, nullptr}, other_entries = entries;
  other_entries.buffers = other_strings;
  ArrowArray column{1, 0, 0, 2, 0, numbers, nullptr, &entries, free_array, nullptr}, other_column = column;
  other_column.dictionary = &other_entries;
  ArrowArray *children[] = {&column}, *other_children[] = {&other_column};
  ArrowArray row{1, 0, 0, 1, 1, root, children, nullptr, free_array, nullptr}, other_row = row;
  other_row.children = other_children;
  LentStream stream{&schema, {&row, &row, &row, &row, &other_row, &row, &row, &row}};
  auto input = stream.Open();
  const auto source = ImportStream(&input);
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  SourceKey wanted{0};
  std::vector<bool> used;
  for (size_t i = 0; i < stream.arrays.size(); ++i) {
    SourceRead read{budget, std::span(&wanted, 1)};
    const auto batch = dynamic_cast<QueryReads&>(*source).NextForQuery(read);
    CHECK(batch && StringColumnView(Columns(*batch)[0]).Get(0) == "x");
    used.push_back(Dictionary(Columns(*batch)[0]) != nullptr);
  }
  CHECK(used == (std::vector<bool>{false, false, true, true, false, false, false, true}));
}

// A dictionary without entries, as in a batch of NULLs, cannot be used. It still replaces the one before.
void AnEmptyDictionaryReplacesTheLast() {
  using namespace quixote::detail;
  const auto free_schema = [](ArrowSchema* s) { s->release = nullptr; };
  const auto free_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema text{"u", "", nullptr, 0, 0, nullptr, nullptr, free_schema, nullptr};
  ArrowSchema key{"i", "key", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &text, free_schema, nullptr};
  ArrowSchema* fields[] = {&key};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr, free_schema, nullptr};
  const int32_t offsets[] = {0, 1}, code = 0;
  const uint8_t null = 0;
  const void *root[] = {nullptr}, *strings[] = {nullptr, offsets, "a"};
  const void *numbers[] = {nullptr, &code}, *nulls[] = {&null, &code};
  ArrowArray entries{1, 0, 0, 3, 0, strings, nullptr, nullptr, free_array, nullptr}, none = entries;
  none.length = 0;
  ArrowArray column{1, 0, 0, 2, 0, numbers, nullptr, &entries, free_array, nullptr};
  ArrowArray null_column{1, 1, 0, 2, 0, nulls, nullptr, &none, free_array, nullptr};
  ArrowArray *children[] = {&column}, *null_children[] = {&null_column};
  int released = 0;
  ArrowArray row{1, 0, 0, 1, 1, root, children, nullptr,
                 [](ArrowArray* a) { ++*static_cast<int*>(a->private_data); a->release = nullptr; }, &released};
  ArrowArray null_row{1, 0, 0, 1, 1, root, null_children, nullptr, free_array, nullptr};
  LentStream stream{&schema, {&row, &null_row}};
  auto input = stream.Open();
  const auto source = ImportStream(&input);
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  SourceKey wanted{0};
  const auto next = [&] {
    SourceRead read{budget, std::span(&wanted, 1)};
    return dynamic_cast<QueryReads&>(*source).NextForQuery(read);
  };
  CHECK(Dictionary(Columns(*next())[0]) && released == 0);
  const auto batch = next();
  CHECK(batch && !Dictionary(Columns(*batch)[0]) && !StringColumnView(Columns(*batch)[0]).Get(0));
  CHECK(released == 1);
}

// The reader keeps the batch that a dictionary came with. It lets go of it however the query ends.
void KeptDictionariesAreReleased() {
  using namespace quixote::detail;
  const auto free_schema = [](ArrowSchema* s) { s->release = nullptr; };
  const auto free_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema text{"u", "", nullptr, 0, 0, nullptr, nullptr, free_schema, nullptr};
  ArrowSchema key{"i", "key", nullptr, 0, 0, nullptr, &text, free_schema, nullptr};
  ArrowSchema* fields[] = {&key};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr, free_schema, nullptr};
  const int32_t offsets[] = {0, 1, 3}, codes[] = {0, 1, 0}, bad_codes[] = {0, 1, 2};
  const void *root[] = {nullptr}, *strings[] = {nullptr, offsets, "abb"};
  const void *numbers[] = {nullptr, codes}, *bad_numbers[] = {nullptr, bad_codes};
  ArrowArray entries{2, 0, 0, 3, 0, strings, nullptr, nullptr, free_array, nullptr};
  ArrowArray column{3, 0, 0, 2, 0, numbers, nullptr, &entries, free_array, nullptr}, bad_column = column;
  bad_column.buffers = bad_numbers;
  ArrowArray *children[] = {&column}, *bad_children[] = {&bad_column};
  enum class End { Read, Limit, Damage, Cancel };
  for (const auto end : {End::Read, End::Limit, End::Damage, End::Cancel}) {
    std::array<std::atomic<int>, 3> released{};
    std::array<ArrowArray, 3> batches;
    for (size_t i = 0; i < batches.size(); ++i)
      batches[i] = {3, 0, 0, 1, 1, root, end == End::Damage && i == 2 ? bad_children : children, nullptr,
                    [](ArrowArray* a) { ++*static_cast<std::atomic<int>*>(a->private_data); a->release = nullptr; }, &released[i]};
    LentStream stream{&schema, {&batches[0], &batches[1], &batches[2]}};
    auto input = stream.Open();
    const auto runtime = MakeTestRuntime({2, 1, 1 << 24});
    {
      Session session(runtime, 1 << 22);
      if (end == End::Cancel) stream.at_end = [&] { session.Cancel(); };
      const auto groups = session.FromSource(ImportStream(&input)).GroupBy({Col("key")}, {CountRows().Alias("n")});
      std::optional<ErrorCode> failed;
      try {
        if (end == End::Limit) CHECK(groups.Limit(1).Collect().num_rows() == 1);
        else CHECK(Values(groups.Sort({{"key"}}).Collect(), 1) == (std::vector<Cell>{int64_t{6}, int64_t{3}}));
      } catch (const EngineError& error) { failed = error.code(); }
      CHECK(failed == (end == End::Damage ? std::optional(ErrorCode::Invalid) : end == End::Cancel ? std::optional(ErrorCode::Cancelled) : std::nullopt));
    }
    runtime->Close();
    CHECK(stream.next >= 1);
    for (size_t i = 0; i < batches.size(); ++i) CHECK(released[i] == (i < stream.next ? 1 : 0));
  }
}

// A query that hands all columns on leaves the check of a stream to its threads, each for the rows that it takes. Every
// wrong offset has to be found, also where the rows of two threads meet, and every null where there must be none.
void ThreadsCheckTheRowsThatTheyHandOn() {
  constexpr int32_t rows = 11, skipped = 1;
  constexpr uint64_t step = 4;
  const auto usual = detail::ReadAheadSettings().step_rows.exchange(step);
  const auto free_schema = [](ArrowSchema* s) { s->release = nullptr; };
  const auto free_array = [](ArrowArray* a) { a->release = nullptr; };
  const char bytes[rows + skipped + 1] = "abcdefghijkl";
  const auto collect = [&](const char* format, const std::array<int32_t, rows + skipped + 1>& ends, uint16_t valid, bool nullable) {
    // Texts, lists of bytes, or a struct with a text. The first row of the column is not part of the batch.
    const bool list = !std::strcmp(format, "+l"), pair = !std::strcmp(format, "+s");
    ArrowSchema inner{pair ? "u" : "C", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, free_schema, nullptr};
    ArrowSchema* inner_schema[] = {&inner};
    ArrowSchema column{format, "t", nullptr, nullable ? ARROW_FLAG_NULLABLE : 0, list || pair, inner_schema, nullptr, free_schema, nullptr};
    ArrowSchema* columns[] = {&column};
    ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, free_schema, nullptr};

    std::array<int32_t, rows + skipped + 1> good_ends;
    for (int32_t i = 0; i <= rows + skipped; ++i) good_ends[i] = i;
    const uint16_t all = UINT16_MAX;
    struct Rows {
      const void *texts[3], *bitmap[1], *values[2];
      ArrowArray item, column, root;
      ArrowArray *items[1], *columns[1];
    } batches[2];
    LentStream stream{&schema, {}};
    for (const bool damaged : {false, true}) {
      auto& b = batches[damaged];
      const void* offsets = damaged ? ends.data() : good_ends.data();
      const void* bitmap = damaged ? &valid : &all;
      b.texts[0] = pair ? nullptr : bitmap; b.texts[1] = offsets; b.texts[2] = bytes;
      b.bitmap[0] = bitmap;
      b.values[0] = nullptr; b.values[1] = bytes;
      constexpr int64_t length = rows + skipped;
      b.item = pair ? ArrowArray{length, 0, 0, 3, 0, b.texts, nullptr, nullptr, free_array, nullptr}
                    : ArrowArray{length, 0, 0, 2, 0, b.values, nullptr, nullptr, free_array, nullptr};
      b.items[0] = &b.item;
      b.column = {rows, -1, skipped, pair ? 1 : list ? 2 : 3, list || pair, pair ? b.bitmap : b.texts, b.items, nullptr, free_array, nullptr};
      b.columns[0] = &b.column;
      static const void* const no_bitmap[] = {nullptr};
      b.root = {rows, 0, 0, 1, 1, const_cast<const void**>(no_bitmap), b.columns, nullptr, free_array, nullptr};
      stream.arrays.push_back(&b.root);
    }
    auto opened = stream.Open();
    const auto runtime = MakeTestRuntime({4, 1, 1 << 24});
    Session session(runtime, 1 << 22);
    try {
      const auto table = session.FromSource(ImportStream(&opened)).Collect();
      CHECK(table.num_rows() == 2 * rows);
      // Otherwise this test says nothing about where the rows of two threads meet.
      for (const auto& batch : table.batches()) CHECK(batch.num_rows() <= step);
      return true;
    } catch (const EngineError& e) {
      CHECK(e.code() == ErrorCode::Invalid);
      return false;
    }
  };
  std::array<int32_t, rows + skipped + 1> ends;
  for (int32_t i = 0; i <= rows + skipped; ++i) ends[i] = i;
  for (const char* format : {"u", "+l", "+s"}) {
    CHECK(collect(format, ends, UINT16_MAX, true));
    for (int32_t at = skipped; at <= rows + skipped; ++at) {
      for (const int32_t wrong : {-1, at - 2, at + 2}) {
        // One text can be longer if the one behind it is shorter, and nobody can see that the last one is too long. The
        // first one has only the skipped row before it.
        if ((wrong > at && at == rows + skipped) || (wrong >= 0 && wrong < at && at == skipped)) continue;
        auto damaged = ends;
        damaged[at] = wrong;
        CHECK(!collect(format, damaged, UINT16_MAX, true));
      }
      if (at == rows + skipped) continue;
      const auto valid = static_cast<uint16_t>(~(1u << at));
      CHECK(collect(format, ends, valid, true) && !collect(format, ends, valid, false));
    }
  }
  detail::ReadAheadSettings().step_rows = usual;
}

// Only the chosen columns of a stream are imported. Each batch is given back once and as a whole.
void SelectedColumns() {
  using namespace quixote::detail::interop;
  const Schema schema{{{"a", Type::Int64, false}, {"b", Type::Int64, true}, {"c", Type::Int64, false}}, {}};
  const auto table = Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2}, {{}, 4}, {5, 6}}), FixtureBatch(schema, {{7}, {8}, {9}})});
  const auto open = [&](std::vector<size_t> columns) {
    ArrowArrayStream stream{};
    ExportTable(table, &stream);
    const auto whole = ImportStream(&stream);
    CHECK(HasColumns(*whole));
    const auto part = SelectColumns(whole, columns);
    // The first one has nothing left.
    CHECK(!HasColumns(*whole) && !whole->Next());
    return part;
  };
  const auto two = open({2, 1});
  CHECK(two->schema() == (Schema{{schema.fields[2], schema.fields[1]}, {}}));
  const auto first = two->Next(), second = two->Next();
  CHECK(first && second && !two->Next() && first->schema() == two->schema());
  const auto read = Table::FromBatches(two->schema(), {*first, *second});
  CHECK(Values(read) == (std::vector<Cell>{5, 6, 9}) && Values(read, 1) == (std::vector<Cell>{{}, 4, 8}));
  const auto none = open({});
  CHECK(none->Next()->num_rows() == 2 && none->Next()->num_rows() == 1 && !none->Next());
  // All columns in order are the stream itself. In another order they are not.
  ArrowArrayStream all{};
  ExportTable(table, &all);
  const auto whole = ImportStream(&all);
  CHECK(SelectColumns(whole, std::array<size_t, 3>{0, 1, 2}) == whole && HasColumns(*whole));
  CHECK(whole->Next()->schema() == schema && whole->Next()->num_rows() == 1 && !whole->Next());
  const auto turned = open({0, 2, 1});
  const auto rows = Table::FromBatches(turned->schema(), {*turned->Next(), *turned->Next()});
  CHECK(Values(rows, 1) == (std::vector<Cell>{5, 6, 9}) && Values(rows, 2) == (std::vector<Cell>{{}, 4, 8}));

  // The only column of a stream, which is the stream itself, and none of it.
  const std::array<size_t, 1> only{0};
  for (const auto columns : {std::span<const size_t>(only), std::span<const size_t>()}) for (const bool damaged : {false, true}) {
    auto counts = std::make_shared<CCounts>();
    ArrowArrayStream stream{};
    ProduceStream(&stream, counts);
    if (damaged) {
      // A batch with fewer columns than the stream has said.
      static int (*next)(ArrowArrayStream*, ArrowArray*);
      next = std::exchange(stream.get_next, [](ArrowArrayStream* from, ArrowArray* out) {
        const auto status = next(from, out);
        if (out->release) out->n_children = 0;
        return status;
      });
    }
    const auto source = SelectColumns(ImportStream(&stream), columns);
    CHECK(source->schema().fields.size() == columns.size());
    bool rejected = false;
    int batches = 0;
    try { while (source->Next()) ++batches; }
    catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
    CHECK(rejected == damaged && batches == (damaged ? 0 : 2));
    CHECK(counts->arrays == (damaged ? 1 : 2) && counts->streams == 1);
  }
  // A cancel before the first read releases the stream at once.
  for (const auto columns : {std::span<const size_t>(only), std::span<const size_t>()}) {
    auto counts = std::make_shared<CCounts>();
    ArrowArrayStream stream{};
    ProduceStream(&stream, counts);
    const auto source = SelectColumns(ImportStream(&stream), columns);
    source->RequestCancel();
    CHECK(counts->streams == 1 && counts->pulls == 0);
  }
}

// The column in the middle has a type that the engine does not have, and the others can be read.
void AColumnThatCannotBeRead() {
  using namespace quixote::detail::interop;
  const Schema schema{{{"a", Type::Int64, false}, {"b", Type::Int64, true}, {"c", Type::Int64, false}}, {}};
  const auto batch = FixtureBatch(schema, {{1, 2}, {{}, 4}, {5, 6}});
  const auto table = Table::FromBatches(schema, {batch, FixtureBatch(schema, {{7}, {8}, {9}})});
  const auto change = [](ArrowSchema* column) { CHECK(ArrowSchemaSetFormat(column, "tiD") == 0); };
  ArrowArrayStream stream{};
  ExportTable(table, &stream);
  static int (*get_schema)(ArrowArrayStream*, ArrowSchema*);
  get_schema = std::exchange(stream.get_schema, [](ArrowArrayStream* from, ArrowSchema* out) {
    const auto status = get_schema(from, out);
    CHECK(ArrowSchemaSetFormat(out->children[1], "tiD") == 0);
    return status;
  });
  const std::string why = "cannot read the Arrow column 'b': the type interval_day_time is not supported";
  const auto refused = [&](const auto& import) {
    try { import(); }
    catch (const EngineError& e) { return e.code() == ErrorCode::NotImplemented && e.what() == why; }
    return false;
  };
  CHECK(refused([&] { (void)ImportStream(&stream); }) && stream.release);

  detail::UnreadColumns unread;
  const auto source = ImportReadable(&stream, unread);
  const detail::UnreadColumns expected{{1, "b", "interval_day_time", why, false}};
  CHECK(unread == expected && source->schema() == (Schema{{schema.fields[0], schema.fields[2]}, {}}));
  // Places in the schema of the source mean the right columns of the stream.
  const auto turned = SelectColumns(source, std::array<size_t, 2>{1, 0});
  const auto rows = Table::FromBatches(turned->schema(), {*turned->Next(), *turned->Next()});
  CHECK(!turned->Next() && Values(rows) == (std::vector<Cell>{5, 6, 9}) && Values(rows, 1) == (std::vector<Cell>{1, 2, 7}));

  Owned<ArrowSchema> types;
  Owned<ArrowArray> values;
  ExportArray(batch, &types.value, &values.value);
  change(types.value.children[1]);
  CHECK(refused([&] { (void)ImportArray(&types.value, &values.value); }) && types.value.release && values.value.release);
  const auto read = ImportReadable(&types.value, values, unread);
  CHECK(unread == expected && Values(Table::FromBatches(read.schema(), {read}), 1) == (std::vector<Cell>{5, 6}));

  // Without any other column there are still rows, which can be counted. Who asks for all columns gets the error.
  Owned<ArrowSchema> alone;
  ExportArray(FixtureBatch({{schema.fields[1]}, {}}, {{4, {}, 5}}), &alone.value, &values.value);
  change(alone.value.children[0]);
  CHECK(refused([&] { (void)ImportArray(&alone.value, &values.value); }) && alone.value.release && values.value.release);
  const auto counted = ImportReadable(&alone.value, values, unread);
  CHECK(unread == (detail::UnreadColumns{{0, "b", "interval_day_time", why, false}}) && counted.schema().fields.empty() && counted.num_rows() == 3);

  // Unread Arrow columns preserve their Arrow nullability flag in both DESCRIBE and information_schema.columns.
  {
    const auto noop_release = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowSchema c0{"l", "id", nullptr, 0, 0, nullptr, nullptr, noop_release, nullptr};
    ArrowSchema c1{"tin", "req_iv", nullptr, 0, 0, nullptr, nullptr, noop_release, nullptr};
    ArrowSchema c2{"tin", "opt_iv", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, noop_release, nullptr};
    ArrowSchema c3{"l", "rating", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, noop_release, nullptr};
    ArrowSchema* children[] = {&c0, &c1, &c2, &c3};
    ArrowSchema root{"+s", "", nullptr, 0, 4, children, nullptr, noop_release, nullptr};
    detail::UnreadColumns arrow_unread;
    const auto readable = ReadSchema(&root, &arrow_unread);
    CHECK(arrow_unread.size() == 2 && !arrow_unread[0].nullable && arrow_unread[1].nullable);
    auto runtime = MakeTestRuntime({1, 1, 16 << 20});
    Session session(runtime, 8 << 20);
    detail::CatalogAccess::RegisterWithKey(session, "arrow_unread",
                                           Table::FromBatches(readable, {FixtureBatch(readable, {{1}, {5}})}),
                                           {}, std::make_shared<const detail::UnreadColumns>(std::move(arrow_unread)));
    const auto utf8_col = [](const Table& table, size_t col) {
      std::vector<std::string> out;
      for (const auto& batch : table.batches()) {
        const auto& data = detail::Columns(batch)[col];
        const auto* offsets = reinterpret_cast<const int32_t*>(data.offsets.data());
        const auto* bytes = reinterpret_cast<const char*>(data.values.data());
        for (uint64_t r = 0; r < batch.num_rows(); ++r) {
          const auto i = data.offset + r;
          out.emplace_back(bytes + offsets[i], static_cast<size_t>(offsets[i + 1] - offsets[i]));
        }
      }
      return out;
    };
    const auto cols = session.Sql("SELECT column_name, ordinal_position, is_nullable "
                                  "FROM information_schema.columns "
                                  "WHERE table_name = 'arrow_unread' ORDER BY ordinal_position").Collect();
    CHECK(utf8_col(cols, 0) == (std::vector<std::string>{"id", "req_iv", "opt_iv", "rating"}));
    CHECK(Values(cols, 1) == (std::vector<Cell>{1, 2, 3, 4}));
    CHECK(utf8_col(cols, 2) == (std::vector<std::string>{"NO", "NO", "YES", "YES"}));
    const auto desc = session.Execute("DESCRIBE arrow_unread").table;
    CHECK(desc && utf8_col(*desc, 2) == (std::vector<std::string>{"NO", "NO", "YES", "YES"}));
    runtime->Close();
  }
}

// Whoever describes a type goes down into it. With an extension type on the outside, that is the first thing that happens, so the
// depth has to be checked before: of 1,000 lists in each other, and of a list whose item is the outermost struct again.
void NoTypeIsDescribedWithoutAnEnd() {
  using namespace quixote::detail::interop;
  const auto release = [](ArrowSchema* schema) { schema->release = nullptr; };
  for (const bool cycle : {false, true}) for (const bool marked : {false, true}) {
    std::vector<ArrowSchema> levels(cycle ? 2 : 1'000);
    std::vector<ArrowSchema*> children(levels.size());
    for (size_t i = 0; i < levels.size(); ++i) {
      const bool last = i + 1 == levels.size();
      children[i] = &levels[last ? 0 : i + 1];
      levels[i] = {i == 0 ? "+s" : last && !cycle ? "l" : "+l", "x", nullptr, 0, last && !cycle ? 0 : 1, &children[i], nullptr, release, nullptr};
    }
    if (marked) levels[0].metadata = "\x01\0\0\0\x14\0\0\0" "ARROW:extension:name" "\x01\0\0\0" "v";
    detail::UnreadColumns unread;
    std::string error;
    try { (void)ReadSchema(&levels[0], &unread); }
    catch (const EngineError& e) { error = e.what(); }
    CHECK(error.find("exceeds 64 levels") != error.npos);
  }
}

// A producer of batches with three texts that counts the release of each part. The second batch can have a wrong offset
// in its last column.
struct CountedParts {
  std::atomic<int> batches{0}, columns[3]{}, made{0};
  BatchSource* reader = nullptr;  // The release of a batch reads from it, if it is set.
  int refused = 0;
};
struct CountedBatch {
  std::shared_ptr<CountedParts> counts;
  int32_t offsets[4]{0, 1, 2, 3}, falling[4]{0, 2, 1, 3};
  const void* none[1]{nullptr};
  const void* buffers[3][3];
  ArrowArray columns[3]{};
  ArrowArray* children[3]{&columns[0], &columns[1], &columns[2]};
};
void ProduceCounted(ArrowArrayStream* out, std::shared_ptr<CountedParts> counts, bool damaged) {
  struct State { std::shared_ptr<CountedParts> counts; bool damaged; };
  *out = {};
  out->private_data = new State{std::move(counts), damaged};
  out->get_schema = [](ArrowArrayStream*, ArrowSchema* schema) {
    quixote::detail::interop::WriteSchema({{{"a", Type::Utf8, true}, {"b", Type::Utf8, true}, {"c", Type::Utf8, true}}, {}}, schema);
    return 0;
  };
  out->get_next = [](ArrowArrayStream* stream, ArrowArray* array) {
    const auto& state = *static_cast<State*>(stream->private_data);
    *array = {};
    const int number = state.counts->made++;
    if (number == 3) return 0;
    auto batch = std::make_unique<CountedBatch>();
    batch->counts = state.counts;
    for (int c = 0; c < 3; ++c) {
      const auto* offsets = state.damaged && number == 1 && c == 2 ? batch->falling : batch->offsets;
      batch->buffers[c][0] = nullptr;
      batch->buffers[c][1] = offsets;
      batch->buffers[c][2] = "xyz";
      batch->columns[c] = {3, 0, 0, 3, 0, batch->buffers[c], nullptr, nullptr, [](ArrowArray* column) {
        ++*static_cast<std::atomic<int>*>(column->private_data);
        column->release = nullptr;
      }, &batch->counts->columns[c]};
    }
    *array = {3, 0, 0, 1, 3, batch->none, batch->children, nullptr, [](ArrowArray* root) {
      const std::unique_ptr<CountedBatch> owned(static_cast<CountedBatch*>(root->private_data));
      for (auto& column : owned->columns) if (column.release) column.release(&column);
      ++owned->counts->batches;
      root->release = nullptr;
      if (!owned->counts->reader) return;
      try { (void)owned->counts->reader->Next(); } catch (const EngineError&) { ++owned->counts->refused; }
    }, batch.get()};
    batch.release();
    return 0;
  };
  out->get_last_error = [](ArrowArrayStream*) -> const char* { return nullptr; };
  out->release = [](ArrowArrayStream* stream) {
    delete static_cast<State*>(stream->private_data);
    stream->release = nullptr;
  };
}

// Each column of each batch is released once, whether the query reads it or not, also after an error, a limit or a cancel.
void EachPartOfAStreamIsReleasedOnce() {
  using namespace quixote::detail::interop;
  auto runtime = Runtime::Make({2, 1, 1 << 20});
  enum class End { Read, Limit, Damage, Unread, Cancel };
  for (const auto end : {End::Read, End::Limit, End::Damage, End::Unread, End::Cancel}) {
    const auto counts = std::make_shared<CountedParts>();
    {
      Session session(runtime, 1 << 19);
      ArrowArrayStream stream{};
      ProduceCounted(&stream, counts, end == End::Damage || end == End::Unread);
      const auto whole = ImportStream(&stream);
      const auto input = session.FromSource(whole->schema(), [whole](const ScanRequest& request) { return SelectColumns(whole, request.columns); });
      const auto text = Col(end == End::Damage ? "c" : "a");
      bool failed = false;
      try {
        if (end == End::Cancel) {
          auto result = input.Select({text}).Stream();
          CHECK(result.Next());
          session.Cancel();
        } else {
          const auto query = input.Select({text.Max().Alias("t")});
          const auto result = end == End::Limit ? input.Select({text}).Limit(2).Collect() : query.Collect();
          CHECK(result.num_rows() == (end == End::Limit ? 2 : 1));
        }
      } catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
      CHECK(failed == (end == End::Damage));
    }
    const int made = std::min(counts->made.load(), 3);
    CHECK(made >= 1 && (made == 3 || end == End::Limit || end == End::Damage || end == End::Cancel));
    CHECK(counts->batches == made && counts->columns[0] == made && counts->columns[1] == made && counts->columns[2] == made);
  }
  runtime->Close();
}

// The release of a batch may use the stream, so it runs when no read holds it any more.
void ReleaseOfABatchReadsTheStream() {
  using namespace quixote::detail::interop;
  const auto counts = std::make_shared<CountedParts>();
  ArrowArrayStream stream{};
  ProduceCounted(&stream, counts, true);
  const auto source = SelectColumns(ImportStream(&stream), std::array<size_t, 1>{2});
  const auto first = source->Next();
  counts->reader = source.get();
  bool rejected = false;
  try { (void)source->Next(); } catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  counts->reader = nullptr;
  CHECK(rejected && counts->refused == 1 && counts->made == 2 && counts->batches == 1 && first->num_rows() == 3);

  // Without columns, as for count(*), nothing holds a batch of the producer. Each release reads the next one here.
  const auto rows = std::make_shared<CountedParts>();
  ProduceCounted(&stream, rows, false);
  const auto none = SelectColumns(ImportStream(&stream), {});
  rows->reader = none.get();
  CHECK(none->Next()->num_rows() == 3 && rows->made == 4 && rows->batches == 3 && !rows->refused);
  rows->reader = nullptr;
}

void PrimitiveAndEmpty() {
  for (bool boolean : {false, true}) {
    for (int rows : {0, 1, 2}) {
      int schemas = 0, arrays = 0;
      ArrowSchema schema{boolean ? "b" : "l", "", nullptr, ARROW_FLAG_NULLABLE,
        0, nullptr, nullptr, [](ArrowSchema* p) {
          ++*static_cast<int*>(p->private_data); p->release = nullptr;
        }, &schemas};
      const int64_t ints[]{91, 18, 27};
      const unsigned char bits[]{0b00000110};
      const unsigned char validity[]{0b00000010};
      const void* buffers[]{rows ? validity : nullptr, rows ? (boolean ? static_cast<const void*>(bits) : ints) : nullptr};
      ArrowArray array{rows, -1, rows ? 1 : 0, 2, 0, buffers, nullptr, nullptr,
        [](ArrowArray* p) { ++*static_cast<int*>(p->private_data); p->release = nullptr; }, &arrays};
      {
        auto batch = ImportArray(&schema, &array);
        CHECK(batch.schema().fields[0].name == "value");
        auto actual = Values(Table::FromBatches(batch.schema(), {batch}));
        if (rows == 0) CHECK(actual.empty());
        if (rows == 1) CHECK(actual == (std::vector<Cell>{boolean ? 1 : 18}));
        if (rows == 2) CHECK(actual == (std::vector<Cell>{boolean ? 1 : 18, {}}));
      }
      CHECK(schemas == 1 && arrays == 1);
    }
  }
}

void AliasesAndChildMove() {
  auto counts = std::make_shared<CCounts>();
  ArrowSchema schema{}; ArrowArray array{};
  ProduceSchema(&schema, counts); ProduceArray(&array, counts);
  schema.children[1]->format = "l";
  *array.children[1] = *array.children[0];
  ArrowSchema exported_schema{}; ArrowArray exported{};
  {
    auto batch = ImportArray(&schema, &array);
    auto runtime = Runtime::Make({1, 1, 65536}); Session session(runtime, 32768);
    auto result = session.FromTable(Table::FromBatches(batch.schema(), {batch})).Collect();
    CHECK(runtime->stats().imported_logical_bytes == 33); // Selected extent: 32 values + 1 validity, once.
    ExportArray(result.batches()[0], &exported_schema, &exported);
    runtime->Close();
  }
  CHECK(counts->arrays == 0);
  // Move a child independently; release the root while keeping the child live.
  {
  auto child = ImportArray(exported_schema.children[0], exported.children[0]);
  exported_schema.release(&exported_schema); exported.release(&exported);
  CHECK(counts->arrays == 0);
  CHECK(Values(Table::FromBatches(child.schema(), {child})) == (std::vector<Cell>{22, {}}));
  }
  CHECK(counts->arrays == 1);
}

void MetadataAndNames() {
  Schema schema{{{"", Type::Int64, false, {{"field", std::string("v\0x", 3)}}}},
                {{std::string("a\0b", 3), "table"}, {"same", "first"}, {"same", "second"}}};
  auto batch = FixtureBatch(schema, {{17}});
  ArrowSchema c_schema{}; ArrowArray array{};
  ExportArray(batch, &c_schema, &array);
  auto restored = ImportArray(&c_schema, &array);
  CHECK(restored.schema() == schema);
  CHECK(Values(Table::FromBatches(restored.schema(), {restored})) == (std::vector<Cell>{17}));
}

void FailedStreamImportAndClose() {
  auto counts = std::make_shared<CCounts>();
  ArrowArrayStream stream{}; ProduceStream(&stream, counts);
  const auto original = stream.get_schema;
  stream.get_schema = [](ArrowArrayStream*, ArrowSchema* out) {
    static const char* unsupported = "tiM";  // a month interval
    *out = {unsupported, "s", nullptr, 0, 0, nullptr, nullptr,
            [](ArrowSchema* p) { p->release = nullptr; }, nullptr};
    return 0;
  };
  bool rejected = false;
  try { (void)ImportStream(&stream); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::NotImplemented; }
  CHECK(rejected && stream.release && counts->streams == 0 && counts->pulls == 0);
  stream.get_schema = original;
  auto source = ImportStream(&stream);
  CHECK(!stream.release);
  source->RequestCancel();
  CHECK(counts->streams == 1 && counts->pulls == 0);
  source.reset();
  CHECK(counts->streams == 1 && counts->schemas == 1);
}

void AllocationRollback() {
  bool success = false;
  // Fail each allocation in turn, through the final batch descriptor/control block.
  for (int permitted = 0; permitted < 100 && !success; ++permitted) {
    auto counts = std::make_shared<CCounts>();
    ArrowSchema schema{}; ArrowArray array{};
    ProduceSchema(&schema, counts); ProduceArray(&array, counts);
    std::optional<Batch> batch;
    bool failed = false;
    FailNewAfter(permitted);
    try { batch = ImportArray(&schema, &array); }
    catch (const std::bad_alloc&) { failed = true; }
    FailNewAfter(-1);
    if (failed) {
      CHECK(schema.release && array.release);
      CHECK(counts->arrays == 0 && counts->schemas == 0);
      schema.release(&schema); array.release(&array);
    } else {
      CHECK(!schema.release && !array.release && batch);
      success = true;
      batch.reset();
    }
    CHECK(counts->arrays == 1 && counts->schemas == 1);
  }
  CHECK(success && FailedNewCount() > 0);
  auto batch = FixtureBatch({{{"x", Type::Int64, false}}}, {{11}});
  success = false;
  for (int permitted = 0; permitted < 100 && !success; ++permitted) {
    ArrowSchema schema{}; ArrowArray array{};
    bool failed = false;
    FailNewAfter(permitted);
    try { ExportArray(batch, &schema, &array); }
    catch (const std::bad_alloc&) { failed = true; }
    FailNewAfter(-1);
    if (failed) CHECK(!schema.release && !array.release);
    else {
      CHECK(schema.release && array.release);
      schema.release(&schema); array.release(&array); success = true;
    }
  }
  CHECK(success);
}

void ErrorMapping() {
  class Failure final : public BatchSource {
   public:
    explicit Failure(int code) : code(code) {}
    const Schema& schema() const override { return schema_; }
    std::optional<Batch> Next() override {
      if (code == 7) throw std::bad_alloc();
      if (code == 8) throw 17;
      throw EngineError(static_cast<ErrorCode>(code), "specific source failure");
    }
    void RequestCancel() noexcept override {}
    Schema schema_{{{"x", Type::Int64, true}}};
    int code;
  };
  auto runtime = Runtime::Make({1, 1, 65536}); Session session(runtime, 32768);
  const int expected[]{EINVAL, EINVAL, ENOMEM, ECANCELED, EIO, ENOSYS, EIO, ENOMEM, EIO};
  for (int code = 0; code < 9; ++code) {
    auto query = session.FromSource(std::make_shared<Failure>(code));
    ArrowArrayStream stream{}; ExportStream(query.Stream(), &stream);
    ArrowArray out{};
    CHECK(stream.get_next(&stream, &out) == expected[code] && !out.release);
    const std::string first = stream.get_last_error(&stream);
    CHECK(!first.empty());
    ArrowSchema schema{};
    CHECK(stream.get_schema(&stream, &schema) == 0); schema.release(&schema);
    CHECK(stream.get_next(&stream, &out) == expected[code] && !out.release);
    CHECK(first == stream.get_last_error(&stream));
    stream.release(&stream);
  }
}

void CancelDuringForeignCall() {
  struct Producer {
    std::latch entered{1}, resume{1};
    std::shared_ptr<CCounts> counts = std::make_shared<CCounts>();
  } producer;
  ArrowArrayStream stream{
    [](ArrowArrayStream* s, ArrowSchema* out) {
      ProduceSchema(out, static_cast<Producer*>(s->private_data)->counts); return 0;
    },
    [](ArrowArrayStream* s, ArrowArray* out) {
      auto& p = *static_cast<Producer*>(s->private_data);
      p.entered.count_down(); p.resume.wait();
      ProduceArray(out, p.counts); return 0;
    }, nullptr,
    [](ArrowArrayStream* s) {
      ++static_cast<Producer*>(s->private_data)->counts->streams; s->release = nullptr;
    }, &producer};
  auto source = ImportStream(&stream);
  bool cancelled = false;
  std::thread caller([&] {
    try { (void)source->Next(); }
    catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  });
  producer.entered.wait();
  source->RequestCancel();
  const auto releases_during_callback = producer.counts->streams.load();
  producer.resume.count_down(); caller.join();
  CHECK(releases_during_callback == 0 && cancelled);
  CHECK(producer.counts->streams == 1 && producer.counts->arrays == 1);
  source.reset(); CHECK(producer.counts->streams == 1 && producer.counts->schemas == 1);
}

// A cancel can arrive after the producer's callback has returned and before
// Next() lets go of the stream. Once both calls are back, the stream must be
// released: a cancelled query never calls Next() again.
void CancelAfterForeignCallReturns() {
  struct Producer {
    std::atomic<bool> returned{false};
    std::shared_ptr<CCounts> counts = std::make_shared<CCounts>();
  };
  int released = 0;
  constexpr int rounds = 2000;
  for (int round = 0; round < rounds; ++round) {
    Producer producer;
    ArrowArrayStream stream{
      [](ArrowArrayStream* s, ArrowSchema* out) {
        ProduceSchema(out, static_cast<Producer*>(s->private_data)->counts); return 0;
      },
      [](ArrowArrayStream* s, ArrowArray* out) {
        auto& p = *static_cast<Producer*>(s->private_data);
        ProduceArray(out, p.counts);
        p.returned.store(true);
        return 0;
      }, nullptr,
      [](ArrowArrayStream* s) {
        ++static_cast<Producer*>(s->private_data)->counts->streams; s->release = nullptr;
      }, &producer};
    auto source = ImportStream(&stream);
    std::thread canceller([&] {
      while (!producer.returned.load()) {}
      source->RequestCancel();
    });
    try { (void)source->Next(); } catch (const EngineError&) {}
    canceller.join();
    released += producer.counts->streams.load();
    source.reset();
  }
  CHECK(released == rounds);
}

// A producer may cancel from its release callback, which comes back into
// RequestCancel() on the same thread. Neither an idle stream nor one that a
// read releases on its way out may wait for itself.
void ReleaseCallbackCancels() {
  struct Producer {
    std::shared_ptr<BatchSource> source;
    std::shared_ptr<CCounts> counts = std::make_shared<CCounts>();
    bool cancel_in_callback = false;
  };
  auto make = [](Producer& producer) {
    ArrowArrayStream stream{
      [](ArrowArrayStream* s, ArrowSchema* out) {
        ProduceSchema(out, static_cast<Producer*>(s->private_data)->counts); return 0;
      },
      [](ArrowArrayStream* s, ArrowArray* out) {
        auto& p = *static_cast<Producer*>(s->private_data);
        if (p.cancel_in_callback) p.source->RequestCancel();
        ProduceArray(out, p.counts); return 0;
      }, nullptr,
      [](ArrowArrayStream* s) {
        auto& p = *static_cast<Producer*>(s->private_data);
        ++p.counts->streams; s->release = nullptr;
        p.source->RequestCancel();
      }, &producer};
    producer.source = ImportStream(&stream);
  };
  Producer idle;
  make(idle);
  idle.source->RequestCancel();
  CHECK(idle.counts->streams == 1);

  Producer reading;
  reading.cancel_in_callback = true;
  make(reading);
  bool cancelled = false;
  try { (void)reading.source->Next(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && reading.counts->streams == 1);
}

void ThrowingReleaseIsContained() {
  int schemas = 0, arrays = 0;
  ArrowSchema schema{"l", "x", nullptr, 0, 0, nullptr, nullptr,
    [](ArrowSchema* s) { ++*static_cast<int*>(s->private_data); throw 31; }, &schemas};
  int64_t value = 7; const void* buffers[]{nullptr, &value};
  ArrowArray array{1, 0, 0, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { ++*static_cast<int*>(a->private_data); throw 32; }, &arrays};
  ArrowSchema exported_schema{}; ArrowArray exported{};
  {
    auto batch = ImportArray(&schema, &array);
    CHECK(!schema.release && !array.release && schemas == 1);
    ExportArray(batch, &exported_schema, &exported);
  }
  CHECK(arrays == 0);
  exported_schema.release(&exported_schema); exported.release(&exported);
  CHECK(arrays == 1 && !exported.release);
}

void PrivateSinkStorageDoesNotExport() {
  using namespace quixote::detail;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  for (uint8_t width : {4, 8}) {
    Schema schema{{{"amount", Type::Decimal128(9, 2), false, {}}}, {}};
    auto storage = MutableBuffer::Allocate(budget, 16);
    std::memset(storage.data(), 0x55, 16);
    const int64_t value = 7;
    std::memcpy(storage.data(), &value, width);
    const Column column{std::move(storage).Freeze(), {}, 0, width};
    const auto batch = MakeSinkBatch(budget, schema, 1, std::span(&column, 1));
    ArrowSchema exported_schema{}; ArrowArray exported_array{};
    bool rejected = false;
    try { ExportArray(batch, &exported_schema, &exported_array); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Internal; }
    const bool untouched = !exported_schema.release && !exported_array.release;
    if (exported_schema.release) exported_schema.release(&exported_schema);
    if (exported_array.release) exported_array.release(&exported_array);
    CHECK(rejected && untouched);
    // A query cannot take it over from another one, either.
    rejected = false;
    BudgetResource scratch(budget);
    try { (void)ImportBatch(budget, &scratch, batch); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Internal; }
    CHECK(rejected);
    CHECK(ledger->stats().held_bytes == 0);
  }
}
void SortReleasesForeignInputOutsidePublication() {
  for (const auto workers : {1u, 2u}) {
    for (const bool streaming : {false, true}) {
      for (const bool cancel : {false, true}) {
        auto runtime = Runtime::Make({workers, 1, 4 << 20});
        Session session(runtime, 1 << 20);
        struct Producer {
          Session* session;
          bool cancel, sent = false;
          int releases = 0;
          const int64_t values[3]{3, 1, 2};
          const void* buffers[2]{nullptr, values};
        } producer{&session, cancel};
        ArrowArrayStream input{
          [](ArrowArrayStream*, ArrowSchema* out) {
            *out = {"l", "x", nullptr, 0, 0, nullptr, nullptr,
              [](ArrowSchema* schema) { schema->release = nullptr; }, nullptr};
            return 0;
          },
          [](ArrowArrayStream* stream, ArrowArray* out) {
            auto& producer = *static_cast<Producer*>(stream->private_data);
            *out = {};
            if (std::exchange(producer.sent, true)) return 0;
            *out = {3, 0, 0, 2, 0, producer.buffers, nullptr, nullptr,
              [](ArrowArray* array) noexcept {
                auto& producer = *static_cast<Producer*>(array->private_data);
                array->release = nullptr;
                ++producer.releases;
                // The sort must permit synchronous cancellation while dropping
                // its last reference, before publishing a table or stream EOF.
                if (producer.cancel) producer.session->Cancel();
              }, &producer};
            return 0;
          }, nullptr,
          [](ArrowArrayStream* stream) { stream->release = nullptr; }, &producer};
        auto query = session.FromSource(ImportStream(&input)).Sort({{"x"}});
        bool cancelled = false;
        try {
          if (streaming) {
            auto stream = query.Stream();
            auto first = stream.Next();
            CHECK(first && Values(Table::FromBatches(first->schema(), {*first})) ==
                (std::vector<Cell>{1, 2, 3}));
            CHECK(!stream.Next());
          } else {
            auto table = query.Collect();
            CHECK(Values(table) == (std::vector<Cell>{1, 2, 3}));
          }
        } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::Cancelled);
          cancelled = true;
        }
        CHECK(cancelled == cancel && producer.releases == 1);
        CHECK(runtime->stats().active_reserved_bytes == 0);
        CHECK(runtime->stats().working_live_bytes == 0);
        runtime->Close();
      }
    }
  }
}

void LimitReleasesForeignInputOutsidePublication() {
  // Four batches of one row, and a stream that wants two of them. By the time the source has ended,
  // the third waits behind the first two, so the limit drops it. Every release in turn cancels the
  // session, or none does. The hook runs after the task, so a lock held at the release would not
  // show. This checks that the query ends, with the right rows or cancelled, and frees every batch.
  for (const auto workers : {1u, 2u}) {
    for (const int cancel_at : {-1, 0, 1, 2, 3}) {
      auto runtime = Runtime::Make({workers, 1, 4 << 20});
      Session session(runtime, 1 << 20);
      struct Producer {
        Session* session;
        int cancel_at, sent = 0;
        std::atomic<int> releases{0};
        std::latch ended{1};
        const int64_t values[4]{0, 1, 2, 3};
        const void* buffers[4][2]{{nullptr, values}, {nullptr, values + 1}, {nullptr, values + 2}, {nullptr, values + 3}};
      } producer{&session, cancel_at};
      ArrowArrayStream input{
        [](ArrowArrayStream*, ArrowSchema* out) {
          *out = {"l", "x", nullptr, 0, 0, nullptr, nullptr,
            [](ArrowSchema* schema) { schema->release = nullptr; }, nullptr};
          return 0;
        },
        [](ArrowArrayStream* stream, ArrowArray* out) {
          auto& producer = *static_cast<Producer*>(stream->private_data);
          *out = {};
          if (producer.sent == 4) { producer.ended.count_down(); return 0; }
          *out = {1, 0, 0, 2, 0, producer.buffers[producer.sent++], nullptr, nullptr,
            [](ArrowArray* array) noexcept {
              auto& producer = *static_cast<Producer*>(array->private_data);
              array->release = nullptr;
              if (producer.releases++ == producer.cancel_at) producer.session->Cancel();
            }, &producer};
          return 0;
        }, nullptr,
        [](ArrowArrayStream* stream) { stream->release = nullptr; }, &producer};
      std::vector<Cell> rows;
      bool cancelled = false;
      {
        auto stream = session.FromSource(ImportStream(&input)).Limit(2).Stream({.max_contexts = 4});
        producer.ended.wait();
        try {
          while (auto batch = stream.Next())
            rows.push_back(Values(Table::FromBatches(batch->schema(), {*batch})).front());
        } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::Cancelled);
          cancelled = true;
        }
      }
      CHECK(cancelled ? cancel_at >= 0 : rows == (std::vector<Cell>{0, 1}));
      CHECK(producer.releases == 4);
      CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
    }
  }
}

void ReplayEmptyListStream() {
  // Both the list offsets and the child's values may be absent in an empty batch.
  const int64_t value = 42;
  const int64_t ends[] = {0, 1};
  const void* buffers[] = {nullptr, nullptr};
  const void* list_data[] = {nullptr, ends};
  const void* item_data[] = {nullptr, &value};
  auto release_schema = [](ArrowSchema* s) { s->release = nullptr; };
  auto release_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema item{"l", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, release_schema};
  ArrowSchema* fields[] = {&item};
  ArrowSchema list{"+L", "xs", nullptr, 0, 1, fields, nullptr, release_schema};
  ArrowArray child{0, 0, 0, 2, 0, buffers, nullptr, nullptr, release_array};
  ArrowArray* children[] = {&child};
  ArrowArray empty{0, 0, 0, 2, 1, buffers, children, nullptr, release_array};
  ArrowArray other_child{1, 0, 0, 2, 0, item_data, nullptr, nullptr, release_array};
  ArrowArray* other_children[] = {&other_child};
  ArrowArray one{1, 0, 0, 2, 1, list_data, other_children, nullptr, release_array};
  struct Producer { ArrowSchema schema; ArrowArray batches[2]; size_t pulls; };
  Producer producer{list, {empty, one}, 0};
  ArrowArrayStream stream{
      [](ArrowArrayStream* s, ArrowSchema* out) {
        *out = static_cast<Producer*>(s->private_data)->schema;
        return 0;
      },
      [](ArrowArrayStream* s, ArrowArray* out) {
        auto& p = *static_cast<Producer*>(s->private_data);
        *out = p.pulls < 2 ? p.batches[p.pulls] : ArrowArray{};
        ++p.pulls;
        return 0;
      }, nullptr, [](ArrowArrayStream* s) { s->release = nullptr; }, &producer};
  auto rt = Runtime::Make({1, 1, 2 << 20});
  Session session(rt, 1 << 20);
  auto q = session.FromSource(ImportStream(&stream));
  auto replay = q.UnionAll(q).Select({Col("xs").ListElement(0)});
  CHECK(replay.schema().fields[0].type == Type::Int64 && producer.pulls == 0);
  CHECK(Values(replay.Collect()) == (std::vector<Cell>{42, 42}));
  CHECK(producer.pulls == 3);
}

void NestedListSlices() {
  const int64_t values[] = {99, 10, 20, 30};
  int32_t offsets[] = {0, 1, 2, 3};
  const void* items[] = {nullptr, values};
  const void* lists[] = {nullptr, offsets};
  auto release_schema = [](ArrowSchema* s) { s->release = nullptr; };
  auto release_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema item{"l", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, release_schema};
  ArrowArray child{3, 0, 1, 2, 0, items, nullptr, nullptr, release_array};
  ArrowSchema* fields[] = {&item};
  ArrowArray* children[] = {&child};
  ArrowSchema schema{"+l", "xs", nullptr, 0, 1, fields, nullptr, release_schema};
  ArrowArray array{2, 0, 1, 2, 1, lists, children, nullptr, release_array};
  for (int scenario = 0; scenario < 4; ++scenario) {
    offsets[1] = scenario == 0 ? -1 : 1;
    offsets[2] = scenario == 1 ? 0 : 2;
    offsets[3] = scenario == 2 ? 4 : 3;
    array.n_children = scenario == 3 ? 0 : 1;
    bool rejected = false;
    try { (void)ImportArray(&schema, &array); }
    catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
    CHECK(rejected && array.release && schema.release);
  }
  array.n_children = 1;
  auto batch = ImportArray(&schema, &array);
  ArrowSchema out_schema{}; ArrowArray out{};
  ExportArray(batch, &out_schema, &out);
  const auto& xs = *out.children[0];
  CHECK(xs.offset == 1 && xs.buffers[1] == offsets);
  CHECK(xs.children[0]->offset == 1 && xs.children[0]->buffers[1] == values);
  {
    auto rt = Runtime::Make({1, 1, 2 << 20});
    Session session(rt, 1 << 20);
    auto q = session.FromTable(Table::FromBatches(batch.schema(), {batch}));
    auto packed = StructPack({{"items", Col("xs")}, {"last", Col("xs").ListElement(-1)}});
    auto output = q.Select({packed.Alias("s")}).Filter(Col("s").StructField("items").ListContains(Lit(int64_t{30})))
        .Select({Col("s").StructField("last"), Col("s").StructField("items").ListLength()}).Collect();
    CHECK(Values(output, 0) == (std::vector<Cell>{30}));
    CHECK(Values(output, 1) == (std::vector<Cell>{1}));
    auto contains = q.Select({Col("xs").ListContains(Lit(int64_t{30})).Alias("a"), Col("xs").ListContains(Col("xs").ListElement(0)).Alias("b"),
                              Col("xs").ListContains(LitNull(Type::Int64)).Alias("c")}).Collect();
    CHECK(Values(contains, 0) == (std::vector<Cell>{0, 1}) && Values(contains, 1) == (std::vector<Cell>{1, 1}));
    CHECK(Values(contains, 2) == (std::vector<Cell>{{}, {}}));
    CHECK(rt->stats().working_live_bytes == 0 && rt->stats().active_reserved_bytes == 0);
  }
  out_schema.release(&out_schema);
  out.release(&out);
}

void MapSlice() {
  auto release_schema = [](ArrowSchema* s) { s->release = nullptr; };
  auto release_array = [](ArrowArray* a) { a->release = nullptr; };
  ArrowSchema key{"l", "key", nullptr, 0, 0, nullptr, nullptr, release_schema};
  ArrowSchema value{"l", "value", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, release_schema};
  ArrowSchema* pair_fields[] = {&key, &value};
  ArrowSchema entries{"+s", "entries", nullptr, 0, 2, pair_fields, nullptr, release_schema};
  ArrowSchema* children[] = {&entries};
  ArrowSchema schema{"+m", "m", nullptr, ARROW_FLAG_MAP_KEYS_SORTED | ARROW_FLAG_NULLABLE, 1, children, nullptr, release_schema};
  int32_t offsets[] = {0, 1, 3};
  int64_t keys[] = {99, 42, 7, 8, 9}, values[] = {42, 10, 20, 30};
  const uint8_t all_valid = 255, has_null = 247;
  const void* kb[] = {&all_valid, keys};
  const void* vb[] = {nullptr, values};
  const void* eb[] = {nullptr};
  const void* mb[] = {nullptr, offsets};
  ArrowArray k{4, -1, 1, 2, 0, kb, nullptr, nullptr, release_array};
  ArrowArray v{4, 0, 0, 2, 0, vb, nullptr, nullptr, release_array};
  ArrowArray* fields[] = {&k, &v};
  ArrowArray e{3, 0, 1, 1, 2, eb, fields, nullptr, release_array};
  ArrowArray* arrays[] = {&e};
  ArrowArray array{1, 0, 1, 2, 1, mb, arrays, nullptr, release_array};
  auto batch = ImportArray(&schema, &array);
  CHECK(batch.schema().fields[0].type == Type::Map(Type::Int64, Type::Int64, true));
  auto runtime = Runtime::Make({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  auto q = session.FromTable(Table::FromBatches(batch.schema(), {batch}));
  auto map = Col("m");
  auto found = q.Select({map.MapGet(Lit(int64_t{8})), map.MapKeys().ListElement(1),
                         map.MapValues().ListElement(1), map.ListLength()}).Collect();
  CHECK(Values(found, 0) == (std::vector<Cell>{20}));
  CHECK(Values(found, 1) == (std::vector<Cell>{9}));
  CHECK(Values(found, 2) == (std::vector<Cell>{30}));
  CHECK(Values(found, 3) == (std::vector<Cell>{2}));
  // The keys 42 and 7 lie before this row.
  found = q.Select({map.MapGet(Lit(int64_t{9})).Alias("a"), map.MapGet(Lit(int64_t{42})).Alias("b"), map.MapGet(Lit(int64_t{7})).Alias("c"),
                    map.MapGet(LitInt8(8)).Alias("d"), map.MapGet(LitNull(Type::Int64)).Alias("e")}).Collect();
  CHECK(Values(found, 0) == (std::vector<Cell>{30}) && Values(found, 1) == (std::vector<Cell>{{}}));
  CHECK(Values(found, 2) == (std::vector<Cell>{{}}) && Values(found, 3) == (std::vector<Cell>{20}));
  CHECK(Values(found, 4) == (std::vector<Cell>{{}}));
  ArrowSchema exported{}; ArrowArray out{};
  ExportArray(batch, &exported, &out);
  CHECK(exported.children[0]->flags & ARROW_FLAG_MAP_KEYS_SORTED);
  CHECK(out.children[0]->buffers[1] == offsets && out.children[0]->offset == 1);
  CHECK(out.children[0]->children[0]->offset == 1);
  CHECK(out.children[0]->children[0]->children[0]->buffers[1] == keys);
  exported.release(&exported); out.release(&out);
  for (int i = 0; i < 5; ++i) {
    array.release = release_array; schema.release = release_schema;
    kb[0] = i == 0 || i == 4 ? &has_null : &all_valid;
    const uint8_t no_entries = 0;
    eb[0] = i == 3 ? &no_entries : nullptr;
    e.null_count = i == 3 ? -1 : 0;
    mb[0] = i == 4 ? &no_entries : nullptr;
    array.null_count = i == 4 ? 1 : 0;
    entries.flags = i == 1 ? ARROW_FLAG_NULLABLE : 0;
    key.flags = i == 2 ? ARROW_FLAG_NULLABLE : 0;
    bool rejected = false;
    try { (void)ImportArray(&schema, &array); }
    catch (const EngineError& ex) { rejected = ex.code() == ErrorCode::Invalid; }
    CHECK(rejected && schema.release && array.release);
  }
}

void TypeValueSemantics() {
  static_assert([]() constexpr {
    Type a = Type::Binary();
    Type b = a;
    Type c;
    c = b;
    Type d = std::move(c);
    b = std::move(d);
    return b == Type::Binary() && Type::Int64 != Type::Utf8 &&
           Type::Date64() == Type::Date64() && Type::TimestampUtc() != Type::TimestampUs();
  }());
  auto make_nested = [](bool sorted) {
    return Type::Struct({
        {"xs", Type::List(Type::Int64)},
        {"m", Type::Map(Type::Utf8, Type::LargeList(Type::Float64), sorted)},
    });
  };
  Type nested = make_nested(true);
  Type copy = nested;
  CHECK(copy == nested && copy == make_nested(true) && copy != make_nested(false));
  // Self-assignment and same-payload assignment keep ref-counted fields valid.
  const Type& self_ref = copy;
  copy = self_ref;
  CHECK(copy == make_nested(true));
  copy = nested;
  CHECK(copy == make_nested(true));
  // Replacing a nested Type with one of its own child fields must not use freed storage.
  Type parent = make_nested(true);
  parent = parent.fields()[1].type;
  CHECK(parent == Type::Map(Type::Utf8, Type::LargeList(Type::Float64), true));
  // Overwriting nested with scalar and scalar with nested releases/retains cleanly.
  copy = Type::Int64;
  CHECK(copy == Type::Int64 && copy.fields().empty());
  copy = parent;
  CHECK(copy == parent);
  // Moving leaves the moved-from Type in a valid scalar state.
  Type moved_ctor = std::move(nested);
  CHECK(moved_ctor == make_nested(true));
  CHECK(nested == Type::Int64 && nested.fields().empty() && nested.ToString() == "int64");
  bool rejected = false;
  try { (void)nested.value_field(); } catch (const EngineError& ex) { rejected = ex.code() == ErrorCode::Type; }
  CHECK(rejected);
  // Move-assigning over an existing nested Type releases the previous target payload.
  Type target = make_nested(false);
  target = std::move(moved_ctor);
  CHECK(target == make_nested(true));
  CHECK(moved_ctor == Type::Int64 && moved_ctor.fields().empty());
  // Indirect self move-assignment leaves the nested Type intact.
  Type* alias = &target;
  target = std::move(*alias);
  CHECK(target == make_nested(true));
}

// Foreign layouts that import by conversion: views, dictionaries with unaligned
// indexes, and malformed references, which must fail without taking the array.
namespace converted {
void NoSchemaRelease(ArrowSchema* s) { s->release = nullptr; }
void NoArrayRelease(ArrowArray* a) { a->release = nullptr; }

std::vector<std::string> Strings(const Batch& batch, int64_t index = 0) {
  ArrowSchema schema{};
  ArrowArray array{};
  ExportArray(batch, &schema, &array);
  const ArrowArray* column = array.n_children ? array.children[index] : &array;
  std::vector<std::string> out;
  const auto* offsets = static_cast<const int32_t*>(column->buffers[1]);
  const auto* data = static_cast<const char*>(column->buffers[2]);
  for (int64_t i = 0; i < column->length; ++i) {
    const int64_t at = column->offset + i;
    out.emplace_back(data + offsets[at], data + offsets[at + 1]);
  }
  array.release(&array);
  schema.release(&schema);
  return out;
}

// A scan that holds a converted batch releases each converted column's source
// at once; the parent still releases its other children later, once.
void ConvertedSourcesReleaseEarly() {
  static int view_releases = 0;
  static const char payload[] = "twenty bytes of text";
  alignas(16) uint8_t views[32] = {};
  const int32_t inline_size = 2, long_size = 20, zero = 0;
  std::memcpy(views, &inline_size, 4);
  std::memcpy(views + 4, "hi", 2);
  std::memcpy(views + 16, &long_size, 4);
  std::memcpy(views + 20, payload, 4);
  std::memcpy(views + 24, &zero, 4);
  std::memcpy(views + 28, &zero, 4);
  int64_t sizes[1] = {20};
  const int32_t ints[2] = {7, 8};
  const void* int_buffers[2] = {nullptr, ints};
  const void* view_buffers[4] = {nullptr, views, payload, sizes};
  const void* struct_buffers[1] = {nullptr};
  ArrowArray int_child{2, 0, 0, 2, 0, int_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray view_child{2, 0, 0, 4, 0, view_buffers, nullptr, nullptr,
                        [](ArrowArray* a) { ++view_releases; a->release = nullptr; }, nullptr};
  ArrowArray* children[2] = {&int_child, &view_child};
  // As the C data interface's example producer: skip children already released.
  ArrowArray parent{2, 0, 0, 1, 2, struct_buffers, children, nullptr, [](ArrowArray* a) {
    for (int64_t i = 0; i < a->n_children; ++i)
      if (a->children[i]->release) a->children[i]->release(a->children[i]);
    a->release = nullptr;
  }, nullptr};
  ArrowSchema int_schema{"i", "n", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema view_schema{"vu", "s", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* child_schemas[2] = {&int_schema, &view_schema};
  ArrowSchema schema{"+s", "", nullptr, 0, 2, child_schemas, nullptr, NoSchemaRelease, nullptr};

  ArrowSchema normalized_schema{};
  detail::interop::NormalizeSchema(&schema, &normalized_schema);
  ArrowArray normalized{};
  detail::interop::NormalizeArray(&schema, &normalized_schema, &parent, &normalized);
  CHECK(view_releases == 0);
  detail::interop::ReleaseConvertedSources(&normalized);
  CHECK(view_releases == 1);
  CHECK(int_child.release);
  {
    const auto batch = detail::interop::ReadArray(&normalized_schema, &normalized);
    CHECK(Strings(batch, 1) == (std::vector<std::string>{"hi", "twenty bytes of text"}));
    ArrowSchema out_schema{};
    ArrowArray out{};
    ExportArray(batch, &out_schema, &out);
    const auto* values = static_cast<const int32_t*>(out.children[0]->buffers[1]);
    CHECK(values[0] == 7 && values[1] == 8);
    out.release(&out);
    out_schema.release(&out_schema);
  }
  CHECK(!int_child.release);
  CHECK(view_releases == 1);
  normalized_schema.release(&normalized_schema);
}

void InlineViews() {
  // An unaligned, sliced array. Unused bytes in each view are not payload.
  uint8_t storage[1 + 5 * 16];
  std::memset(storage, 0xff, sizeof(storage));
  auto* views = storage + 1;
  const void* buffers[]{nullptr, views, nullptr};
  for (const auto& strings : {std::vector<std::string>{"F", "A", "N", "Z"},
                              std::vector<std::string>{"F", "", "AB", "Z"},
                              std::vector<std::string>{"F", "", "twelve bytes", "Z"}}) {
    for (size_t i = 0; i < strings.size(); ++i) {
      const int32_t size = strings[i].size();
      auto* entry = views + (i + 1) * 16;
      std::memcpy(entry, &size, 4);
      std::memcpy(entry + 4, strings[i].data(), size);
    }
    ArrowSchema schema{"vu", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowArray array{4, 0, 1, 3, 0, buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    CHECK(Strings(ImportArray(&schema, &array)) == strings);
  }
  // A truncated length check would mistake the last view for one byte.
  const int32_t invalid = -255;
  std::memcpy(views + 4 * 16, &invalid, 4);
  ArrowSchema schema{"vu", "v", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowArray array{1, 0, 4, 3, 0, buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  bool rejected = false;
  try { (void)ImportArray(&schema, &array); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected && array.release);
}

void OneByteViewTail() {
  // The last length decides whether a sliced, unaligned flag column can
  // use consecutive offsets. It may also be a reference or malformed.
  uint8_t storage[1 + 34 * 16]{};
  auto* views = storage + 1;
  const char payload[] = "external tail";
  const int64_t size = 13;
  const void* buffers[]{nullptr, views, payload, &size};
  std::vector<std::string> expected;
  for (int i = 1; i <= 33; ++i) {
    views[i * 16] = 1;
    views[i * 16 + 4] = 'A' + i % 26;
    expected.emplace_back(1, views[i * 16 + 4]);
  }
  for (int32_t length : {1, 0, 13, 257}) {
    auto* tail = views + 33 * 16;
    std::memcpy(tail, &length, 4);
    if (length >= 13) std::memcpy(tail + 4, payload, 4);
    ArrowSchema schema{"vu", "v", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowArray array{33, 0, 1, 4, 0, buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    if (length == 257) {
      bool rejected = false;
      try { (void)ImportArray(&schema, &array); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      CHECK(rejected && array.release);
    } else {
      if (!length) expected.back().clear();
      if (length == 13) expected.back() = payload;
      CHECK(Strings(ImportArray(&schema, &array)) == expected);
    }
  }
}

void ImportsAndRejects() {
  // string_view: one inline value, one referencing a 20-byte data buffer.
  static const char payload[] = "twenty bytes of text";
  alignas(16) uint8_t views[32] = {};
  const int32_t inline_size = 2, long_size = 20, buffer = 0, offset = 0;
  std::memcpy(views, &inline_size, 4);
  std::memcpy(views + 4, "hi", 2);
  std::memcpy(views + 16, &long_size, 4);
  std::memcpy(views + 16 + 4, payload, 4);
  std::memcpy(views + 16 + 8, &buffer, 4);
  std::memcpy(views + 16 + 12, &offset, 4);
  int64_t sizes[1] = {20};
  const void* view_buffers[4] = {nullptr, views, payload, sizes};
  ArrowSchema view_schema{"vu", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowArray view_array{2, 0, 0, 4, 0, view_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  CHECK(Strings(ImportArray(&view_schema, &view_array)) == (std::vector<std::string>{"hi", "twenty bytes of text"}));

  // Nulls and an array offset: the slice skips the first view.
  {
    alignas(16) uint8_t sliced[64] = {};
    const int32_t skip_size = 4, hi_size = 2;
    std::memcpy(sliced, &skip_size, 4);
    std::memcpy(sliced + 4, "skip", 4);
    std::memcpy(sliced + 32, &hi_size, 4);
    std::memcpy(sliced + 32 + 4, "hi", 2);
    std::memcpy(sliced + 48, views + 16, 16);
    const uint8_t validity = 0b1101;  // view 1 is null
    const void* buffers[4] = {&validity, sliced, payload, sizes};
    ArrowSchema schema{"vu", "v", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowArray array{3, 1, 1, 4, 0, buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    const auto batch = ImportArray(&schema, &array);
    ArrowSchema out_schema{};
    ArrowArray out{};
    ExportArray(batch, &out_schema, &out);
    const ArrowArray* column = out.n_children ? out.children[0] : &out;
    const auto* bits = static_cast<const uint8_t*>(column->buffers[0]);
    const auto valid = [&](int64_t i) { return (bits[(column->offset + i) / 8] >> ((column->offset + i) % 8)) & 1; };
    CHECK(column->length == 3);
    CHECK(bits);
    CHECK(!valid(0) && valid(1) && valid(2));
    out.release(&out);
    out_schema.release(&out_schema);
    CHECK(Strings(batch) == (std::vector<std::string>{"", "hi", "twenty bytes of text"}));
  }

  // A reference past its buffer fails, and the caller keeps its array.
  const int32_t bad_offset = 10;
  std::memcpy(views + 16 + 12, &bad_offset, 4);
  view_schema.release = NoSchemaRelease;
  ArrowArray bad_view{2, 0, 0, 4, 0, view_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  bool rejected = false;
  try { (void)ImportArray(&view_schema, &bad_view); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  CHECK(rejected && bad_view.release);

  // A dictionary whose int32 indexes start at an odd address.
  static const int32_t value_offsets[3] = {0, 1, 3};
  static const char value_data[] = "abc";
  const void* value_buffers[3] = {nullptr, value_offsets, value_data};
  ArrowArray values{2, 0, 0, 3, 0, value_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  alignas(4) uint8_t raw[1 + 3 * 4];  // indexes start one byte past an int32 boundary
  const int32_t indexes[3] = {1, 0, 1};
  std::memcpy(raw + 1, indexes, sizeof(indexes));
  const void* index_buffers[2] = {nullptr, raw + 1};
  ArrowSchema value_schema{"u", "", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema dict_schema{"i", "d", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &value_schema, NoSchemaRelease, nullptr};
  ArrowArray dict{3, 0, 0, 2, 0, index_buffers, nullptr, &values, NoArrayRelease, nullptr};
  CHECK(Strings(ImportArray(&dict_schema, &dict)) == (std::vector<std::string>{"bc", "a", "bc"}));

  // An index past the dictionary fails.
  const int32_t past = 2;
  std::memcpy(raw + 1, &past, 4);
  dict_schema.release = NoSchemaRelease;
  value_schema.release = NoSchemaRelease;
  values.release = NoArrayRelease;
  ArrowArray bad_dict{3, 0, 0, 2, 0, index_buffers, nullptr, &values, NoArrayRelease, nullptr};
  rejected = false;
  try { (void)ImportArray(&dict_schema, &bad_dict); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  CHECK(rejected && bad_dict.release);

  // Dictionary values carrying an extension type are not reinterpreted as storage.
  std::memcpy(raw + 1, indexes, sizeof(indexes));
  std::string metadata(4, '\0');
  const auto put = [&](std::string_view text) {
    const int32_t n = static_cast<int32_t>(text.size());
    metadata.append(reinterpret_cast<const char*>(&n), 4);
    metadata.append(text);
  };
  const int32_t pairs = 1;
  std::memcpy(metadata.data(), &pairs, 4);
  put("ARROW:extension:name");
  put("example.ext");
  ArrowSchema ext_values{"u", "", metadata.data(), 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema ext_dict{"i", "d", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &ext_values, NoSchemaRelease, nullptr};
  values.release = NoArrayRelease;
  ArrowArray ext_array{3, 0, 0, 2, 0, index_buffers, nullptr, &values, NoArrayRelease, nullptr};
  rejected = false;
  try { (void)ImportArray(&ext_dict, &ext_array); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::NotImplemented; }
  CHECK(rejected && ext_array.release);

  // Malformed foreign input fails with Invalid and leaves the caller its array.
  const auto rejects = [&](ArrowSchema* schema, ArrowArray* array) {
    bool invalid = false;
    try { (void)ImportArray(schema, array); }
    catch (const EngineError& e) { invalid = e.code() == ErrorCode::Invalid; }
    return invalid && array->release;
  };
  // A struct with a converted float16 column beside a released, unconverted column.
  static const uint16_t halves[1] = {0x3c00};  // 1.0
  static const int32_t ints[1] = {5};
  const void* half_buffers[2] = {nullptr, halves};
  const void* int_buffers[2] = {nullptr, ints};
  ArrowSchema half_schema{"e", "h", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema int_schema{"i", "i", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* fields[2] = {&half_schema, &int_schema};
  ArrowSchema root{"+s", "", nullptr, 0, 2, fields, nullptr, NoSchemaRelease, nullptr};
  ArrowArray half_array{1, 0, 0, 2, 0, half_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray released_ints{1, 0, 0, 2, 0, int_buffers, nullptr, nullptr, nullptr, nullptr};
  ArrowArray* columns[2] = {&half_array, &released_ints};
  static const void* struct_buffers[1] = {nullptr};
  ArrowArray row{1, 0, 0, 1, 2, struct_buffers, columns, nullptr, NoArrayRelease, nullptr};
  CHECK(rejects(&root, &row));

  // A struct schema with a null child beside a convertible column.
  ArrowSchema* holey[2] = {&half_schema, nullptr};
  ArrowSchema holey_root{"+s", "", nullptr, 0, 2, holey, nullptr, NoSchemaRelease, nullptr};
  ArrowArray holey_row{1, 0, 0, 1, 2, struct_buffers, columns, nullptr, NoArrayRelease, nullptr};
  CHECK(rejects(&holey_root, &holey_row));

  // A null count with no validity buffer.
  ArrowSchema lone_half{"e", "h", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowArray counted{1, 1, 0, 2, 0, half_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  CHECK(rejects(&lone_half, &counted));

  // Empty strings whose offsets start past zero need no data buffer.
  static const int32_t empty_offsets[2] = {5, 5};
  const void* empty_buffers[3] = {nullptr, empty_offsets, nullptr};
  ArrowArray empty_values{1, 0, 0, 3, 0, empty_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  static const int32_t zero_index[1] = {0};
  const void* zero_buffers[2] = {nullptr, zero_index};
  ArrowSchema empty_value_schema{"u", "", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema empty_dict{"i", "d", nullptr, 0, 0, nullptr, &empty_value_schema, NoSchemaRelease, nullptr};
  ArrowArray empty_dict_array{1, 0, 0, 2, 0, zero_buffers, nullptr, &empty_values, NoArrayRelease, nullptr};
  CHECK(Strings(ImportArray(&empty_dict, &empty_dict_array)) == (std::vector<std::string>{""}));
}

void NestedNormalizationAndRollback() {
  static int item_releases = 0;
  static const char payload[] = "twenty bytes of text";
  alignas(16) uint8_t views[32] = {};
  const int32_t inline_size = 2, long_size = 20, zero = 0;
  std::memcpy(views, &inline_size, 4);
  std::memcpy(views + 4, "hi", 2);
  std::memcpy(views + 16, &long_size, 4);
  std::memcpy(views + 20, payload, 4);
  std::memcpy(views + 24, &zero, 4);
  std::memcpy(views + 28, &zero, 4);
  int64_t sizes[1] = {20};
  const void* view_buffers[4] = {nullptr, views, payload, sizes};
  const int32_t list_offsets[3] = {0, 1, 2};
  const void* list_buffers[2] = {nullptr, list_offsets};
  const int32_t ids[2] = {10, 20};
  const void* id_buffers[2] = {nullptr, ids};
  const void* struct_buffers[1] = {nullptr};

  ArrowSchema id_schema{"i", "id", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema item_schema{"vu", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* list_child_schemas[1] = {&item_schema};
  ArrowSchema list_schema{"+l", "tags", nullptr, ARROW_FLAG_NULLABLE, 1, list_child_schemas, nullptr, NoSchemaRelease,
                          nullptr};
  ArrowSchema* root_child_schemas[2] = {&id_schema, &list_schema};
  ArrowSchema root_schema{"+s", "", nullptr, 0, 2, root_child_schemas, nullptr, NoSchemaRelease, nullptr};

  CHECK(detail::interop::NeedsNormalize(&root_schema));

  // Nested limit rejection leaves the caller's original array untouched.
  ArrowArray item_fail{2, 0, 0, 4, 0, view_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* list_fail_children[1] = {&item_fail};
  ArrowArray list_fail{2, 0, 0, 2, 1, list_buffers, list_fail_children, nullptr, NoArrayRelease, nullptr};
  ArrowArray id_fail{2, 0, 0, 2, 0, id_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* root_fail_children[2] = {&id_fail, &list_fail};
  ArrowArray root_fail{2, 0, 0, 1, 2, struct_buffers, root_fail_children, nullptr, NoArrayRelease, nullptr};

  ArrowSchema norm_schema{};
  detail::interop::NormalizeSchema(&root_schema, &norm_schema);
  CHECK(!detail::interop::NeedsNormalize(&norm_schema));
  ArrowArray norm_fail{};
  bool limited = false;
  try {
    (void)detail::interop::NormalizeArray(&root_schema, &norm_schema, &root_fail, &norm_fail, {.max_bytes = 4});
  } catch (const EngineError& e) {
    limited = e.code() == ErrorCode::ResourceLimit;
  }
  CHECK(limited && root_fail.release && !norm_fail.release);

  // Nested ReleaseConvertedSources releases the converted grandchild early while keeping parent buffers alive.
  item_releases = 0;
  ArrowArray item_ok{2, 0, 0, 4, 0, view_buffers, nullptr, nullptr,
                     [](ArrowArray* a) { ++item_releases; a->release = nullptr; }, nullptr};
  ArrowArray* list_ok_children[1] = {&item_ok};
  ArrowArray list_ok{2, 0, 0, 2, 1, list_buffers, list_ok_children, nullptr, [](ArrowArray* a) {
    for (int64_t i = 0; i < a->n_children; ++i)
      if (a->children[i]->release) a->children[i]->release(a->children[i]);
    a->release = nullptr;
  }, nullptr};
  ArrowArray id_ok{2, 0, 0, 2, 0, id_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* root_ok_children[2] = {&id_ok, &list_ok};
  ArrowArray root_ok{2, 0, 0, 1, 2, struct_buffers, root_ok_children, nullptr, [](ArrowArray* a) {
    for (int64_t i = 0; i < a->n_children; ++i)
      if (a->children[i]->release) a->children[i]->release(a->children[i]);
    a->release = nullptr;
  }, nullptr};

  ArrowArray normalized{};
  (void)detail::interop::NormalizeArray(&root_schema, &norm_schema, &root_ok, &normalized);
  CHECK(item_releases == 0);
  detail::interop::ReleaseConvertedSources(&normalized);
  CHECK(item_releases == 1 && list_ok.release && id_ok.release);
  {
    const auto batch = detail::interop::ReadArray(&norm_schema, &normalized);
    CHECK(batch.num_rows() == 2);
    CHECK(batch.schema().fields[1].type == Type::List(Field{"item", Type::Utf8, true, {}}));
  }
  CHECK(!id_ok.release && !list_ok.release && item_releases == 1);
  norm_schema.release(&norm_schema);
}

// PyArrow leaves index 0 in the fields of a null record, also if the dictionary has no values.
void IndexesThatNoRowShows() {
  // A bitmap of one byte for one row, and twenty indexes: nothing may look for the other rows in the bitmap.
  const std::vector<uint8_t> null_record(1, 0);
  const std::vector<int32_t> indexes(20, 0);
  const int32_t no_offsets[1] = {0};
  const auto import = [&](const uint8_t* outer_bits, const uint8_t* inner_bits, int64_t nulls) {
    ArrowSchema text{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema field{"i", "f", nullptr, 0, 0, nullptr, &text, NoSchemaRelease, nullptr};
    ArrowSchema* inner_fields[1] = {&field};
    ArrowSchema inner{"+s", "inner", nullptr, ARROW_FLAG_NULLABLE, 1, inner_fields, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* outer_fields[1] = {&inner};
    ArrowSchema outer{"+s", "outer", nullptr, ARROW_FLAG_NULLABLE, 1, outer_fields, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* columns[1] = {&outer};
    ArrowSchema root{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};

    const void* text_buffers[3] = {nullptr, no_offsets, nullptr};
    ArrowArray texts{0, 0, 0, 3, 0, text_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    const void* field_buffers[2] = {nullptr, indexes.data()};
    ArrowArray field_array{20, 0, 0, 2, 0, field_buffers, nullptr, &texts, NoArrayRelease, nullptr};
    ArrowArray* inner_children[1] = {&field_array};
    const void* inner_buffers[1] = {inner_bits};
    ArrowArray inner_array{1, inner_bits ? nulls : 0, 0, 1, 1, inner_buffers, inner_children, nullptr, NoArrayRelease, nullptr};
    ArrowArray* outer_children[1] = {&inner_array};
    const void* outer_buffers[1] = {outer_bits};
    ArrowArray outer_array{1, outer_bits ? nulls : 0, 0, 1, 1, outer_buffers, outer_children, nullptr, NoArrayRelease, nullptr};
    ArrowArray* root_children[1] = {&outer_array};
    const void* root_buffers[1] = {nullptr};
    ArrowArray root_array{1, 0, 0, 1, 1, root_buffers, root_children, nullptr, NoArrayRelease, nullptr};
    try {
      return ImportArray(&root, &root_array).num_rows() == 1;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid);
      return false;
    }
  };
  CHECK(import(null_record.data(), nullptr, 1));
  CHECK(import(nullptr, null_record.data(), -1));
  // Without nulls, the import leaves the bitmap out, so the row shows the field.
  CHECK(!import(nullptr, null_record.data(), 0));
  CHECK(!import(nullptr, nullptr, 0));
}

// A fixed-size list imports as a list. Its items are not copied, and a slice of a large array only gets offsets for its
// own rows.
struct FixedSizeLists {
  static void ReleaseTree(ArrowArray* a) {
    for (int64_t i = 0; i < a->n_children; ++i)
      if (a->children[i]->release) a->children[i]->release(a->children[i]);
    a->release = nullptr;
  }
  // Twelve rows of three numbers behind one that belongs to no row. Row 10 is null, and so is the last number of row 11.
  int32_t numbers[37];
  uint8_t valid_rows[2] = {0xff, 0b1011};
  uint8_t valid_numbers[5] = {0xff, 0xff, 0xff, 0xff, 0b01111};
  const void* number_buffers[2] = {valid_numbers, numbers};
  const void* row_buffers[1] = {valid_rows};
  ArrowSchema number{"i", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* fields[1] = {&number};
  ArrowSchema schema{"+w:3", "v", nullptr, ARROW_FLAG_NULLABLE, 1, fields, nullptr, NoSchemaRelease, nullptr};
  ArrowArray items{36, 1, 1, 2, 0, number_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* children[1] = {&items};
  ArrowArray array{3, 1, 9, 1, 1, row_buffers, children, nullptr, ReleaseTree, nullptr};
  FixedSizeLists() {
    for (int32_t i = 0; i < 37; ++i) numbers[i] = i - 1;
  }
};

void FixedSizeListsBecomeLists() {
  FixedSizeLists in;
  const auto batch = ImportArray(&in.schema, &in.array);
  CHECK(!in.array.release && in.items.release);  // The batch keeps the numbers.
  CHECK(batch.num_rows() == 3 && batch.schema().fields[0].type == Type::List(Field{"item", Type::Int32}));
  ArrowSchema schema{};
  ArrowArray out{};
  ExportArray(batch, &schema, &out);
  const auto& lists = *out.children[0];
  const auto& items = *lists.children[0];
  CHECK(items.buffers[1] == in.numbers);
  CHECK(lists.offset < 8);
  const auto* offsets = static_cast<const int32_t*>(lists.buffers[1]) + lists.offset;
  CHECK(offsets[0] == 0 && offsets[1] == 3 && offsets[2] == 6 && offsets[3] == 9);
  CHECK(in.numbers[items.offset + offsets[0]] == 27 && in.numbers[items.offset + offsets[2]] == 33);
  schema.release(&schema);
  out.release(&out);

  auto runtime = MakeTestRuntime({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  const auto result = session.FromTable(Table::FromBatches(batch.schema(), {batch}))
      .Select({Col("v").ListLength().Alias("n"), Col("v").ListElement(0).Alias("first"), Col("v").ListElement(2).Alias("last")})
      .Collect();
  CHECK(Values(result, 0) == (std::vector<Cell>{3, {}, 3}));
  CHECK(Values(result, 1) == (std::vector<Cell>{27, {}, 33}));
  CHECK(Values(result, 2) == (std::vector<Cell>{29, {}, {}}));
}

void EmptyFixedSizeLists() {
  FixedSizeLists none;
  none.schema.format = "+w:0";
  none.items.length = none.items.null_count = 0;
  const auto empty = ImportArray(&none.schema, &none.array);
  auto runtime = MakeTestRuntime({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  const auto lengths = session.FromTable(Table::FromBatches(empty.schema(), {empty})).Select({Col("v").ListLength()}).Collect();
  CHECK(Values(lengths, 0) == (std::vector<Cell>{0, {}, 0}));

  FixedSizeLists rows;
  rows.array.length = rows.array.null_count = 0;
  CHECK(ImportArray(&rows.schema, &rows.array).num_rows() == 0);
}

// Only the items of the rows are converted, and the source of the converted items can go early.
void FixedSizeListsConvertTheirItems() {
  static int releases = 0;
  static const char payload[] = "twenty bytes of text";
  alignas(16) uint8_t views[64] = {};
  const int32_t two = 2, twenty = 20, broken = 7;
  std::memcpy(views, &twenty, 4);      // Refers to a buffer that does not exist, but no row has this view.
  std::memcpy(views + 8, &broken, 4);
  std::memcpy(views + 16, &twenty, 4);
  std::memcpy(views + 32, &two, 4);
  std::memcpy(views + 36, "hi", 2);
  std::memcpy(views + 48, &two, 4);
  std::memcpy(views + 52, "yo", 2);
  int64_t sizes[1] = {20};
  const void* view_buffers[4] = {nullptr, views, payload, sizes};
  const void* no_nulls[1] = {nullptr};
  ArrowSchema text{"vu", "item", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* texts[1] = {&text};
  ArrowSchema inner{"+w:1", "item", nullptr, 0, 1, texts, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* inners[1] = {&inner};
  ArrowSchema outer{"+w:3", "v", nullptr, 0, 1, inners, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* columns[1] = {&outer};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};
  ArrowArray views_array{4, 0, 0, 4, 0, view_buffers, nullptr, nullptr, [](ArrowArray* a) { ++releases; a->release = nullptr; }, nullptr};
  ArrowArray* view_children[1] = {&views_array};
  ArrowArray inner_array{3, 0, 1, 1, 1, no_nulls, view_children, nullptr, FixedSizeLists::ReleaseTree, nullptr};
  ArrowArray* inner_children[1] = {&inner_array};
  ArrowArray outer_array{1, 0, 0, 1, 1, no_nulls, inner_children, nullptr, FixedSizeLists::ReleaseTree, nullptr};
  ArrowArray* outer_children[1] = {&outer_array};
  ArrowArray root{1, 0, 0, 1, 1, no_nulls, outer_children, nullptr, FixedSizeLists::ReleaseTree, nullptr};

  ArrowSchema normalized_schema{};
  detail::interop::NormalizeSchema(&schema, &normalized_schema);
  CHECK(!detail::interop::NeedsNormalize(&normalized_schema));
  ArrowArray normalized{};
  bool limited = false;
  try {
    (void)detail::interop::NormalizeArray(&schema, &normalized_schema, &root, &normalized, {.max_bytes = 23});
  } catch (const EngineError& e) {
    limited = e.code() == ErrorCode::ResourceLimit;
  }
  CHECK(limited && root.release && !normalized.release && releases == 0);
  (void)detail::interop::NormalizeArray(&schema, &normalized_schema, &root, &normalized);
  detail::interop::ReleaseConvertedSources(&normalized);
  CHECK(releases == 1);
  {
    const auto batch = detail::interop::ReadArray(&normalized_schema, &normalized);
    CHECK(batch.schema().fields[0].type == Type::List(Field{"item", Type::List(Field{"item", Type::Utf8}), false}));
    ArrowSchema out_schema{};
    ArrowArray out{};
    ExportArray(batch, &out_schema, &out);
    const auto& items = *out.children[0]->children[0]->children[0];
    const auto* offsets = static_cast<const int32_t*>(items.buffers[1]) + items.offset;
    CHECK(items.length == 3);
    CHECK(std::string(static_cast<const char*>(items.buffers[2]) + offsets[0], offsets[3] - offsets[0]) == "twenty bytes of texthiyo");
    out_schema.release(&out_schema);
    out.release(&out);
  }
  CHECK(releases == 1 && !root.release);
  normalized_schema.release(&normalized_schema);
}

// A slice of records converts only its own values, also inside a fixed-size list.
void SlicesOfRecordsConvertTheirValues() {
  // Forty records of a byte and a number, two in each list. Record 21 is null.
  char bytes[40];
  int32_t numbers[40];
  for (int32_t i = 0; i < 40; ++i) {
    bytes[i] = static_cast<char>('A' + i);
    numbers[i] = i;
  }
  const uint8_t valid[5] = {0xff, 0xff, 0b11011111, 0xff, 0xff};
  const void* byte_buffers[2] = {nullptr, bytes};
  const void* number_buffers[2] = {nullptr, numbers};
  const void* record_buffers[1] = {valid};
  const void* no_nulls[1] = {nullptr};
  ArrowSchema byte{"w:1", "b", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema number{"i", "n", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* fields[2] = {&byte, &number};
  ArrowSchema record{"+s", "item", nullptr, ARROW_FLAG_NULLABLE, 2, fields, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* items[1] = {&record};
  ArrowSchema list{"+w:2", "v", nullptr, 0, 1, items, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* columns[1] = {&list};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};
  ArrowArray byte_array{40, 0, 0, 2, 0, byte_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray number_array{40, 0, 0, 2, 0, number_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* field_arrays[2] = {&byte_array, &number_array};
  ArrowArray records{40, 1, 0, 1, 2, record_buffers, field_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
  ArrowArray* item_arrays[1] = {&records};
  ArrowArray lists{2, 0, 10, 1, 1, no_nulls, item_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
  ArrowArray* column_arrays[1] = {&lists};
  ArrowArray root{2, 0, 0, 1, 1, no_nulls, column_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};

  ArrowSchema normalized_schema{};
  detail::interop::NormalizeSchema(&schema, &normalized_schema);
  ArrowArray normalized{};
  // Five offsets of the lists, and eight strings of one byte. All forty strings need more than 200 bytes.
  CHECK(detail::interop::NormalizeArray(&schema, &normalized_schema, &root, &normalized, {.max_bytes = 66}) == 66);
  const auto batch = detail::interop::ReadArray(&normalized_schema, &normalized);
  normalized_schema.release(&normalized_schema);
  auto runtime = MakeTestRuntime({1, 1, 2 << 20});
  Session session(runtime, 1 << 20);
  const auto result = session.FromTable(Table::FromBatches(batch.schema(), {batch}))
      .Select({Col("v").ListElement(0).StructField("b").Alias("b0"), Col("v").ListElement(0).StructField("n").Alias("n0"),
               Col("v").ListElement(1).StructField("b").Alias("b1"), Col("v").ListElement(1).StructField("n").Alias("n1")})
      .Collect();
  CHECK(result.batches().size() == 1);
  CHECK(Strings(result.batches()[0], 0) == (std::vector<std::string>{"U", "W"}));
  CHECK(Values(result, 1) == (std::vector<Cell>{20, 22}));
  CHECK(Strings(result.batches()[0], 2).back() == "X");
  CHECK(Values(result, 3) == (std::vector<Cell>{{}, 23}));
}

// A slice of lists converts the items of its own rows. The items before them need new offsets, those after them do not.
template <class Offset>
void SlicesOfListsConvertTheirItems() {
  // Forty lists of two items of one byte. The offsets start at an odd address. List 21 is null.
  std::vector<uint8_t> storage(1 + 41 * sizeof(Offset));
  const auto set_offset = [&](int64_t row, Offset value) {
    std::memcpy(storage.data() + 1 + row * sizeof(Offset), &value, sizeof(Offset));
  };
  for (int i = 0; i <= 40; ++i) set_offset(i, static_cast<Offset>(2 * i));
  char bytes[80];
  for (int i = 0; i < 80; ++i) bytes[i] = static_cast<char>('0' + i);
  const uint8_t valid[5] = {0xff, 0xff, 0b11011111, 0xff, 0xff};
  const void* byte_buffers[2] = {nullptr, bytes};
  const void* list_buffers[2] = {valid, storage.data() + 1};
  const void* no_nulls[1] = {nullptr};
  ArrowSchema byte{"w:1", "item", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* items[1] = {&byte};
  ArrowSchema list{sizeof(Offset) == 8 ? "+L" : "+l", "v", nullptr, ARROW_FLAG_NULLABLE, 1, items, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* columns[1] = {&list};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema normalized_schema{};
  detail::interop::NormalizeSchema(&schema, &normalized_schema);
  // The bytes that the conversion needs, or nothing if it does not fit or the array is wrong, and the items of the rows.
  const auto convert = [&](int64_t offset, int64_t length, uint64_t limit, std::string& text) -> std::optional<uint64_t> {
    ArrowArray byte_array{80, 0, 0, 2, 0, byte_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    ArrowArray* item_arrays[1] = {&byte_array};
    ArrowArray lists{length, -1, offset, 2, 1, list_buffers, item_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    ArrowArray* column_arrays[1] = {&lists};
    ArrowArray root{length, 0, 0, 1, 1, no_nulls, column_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    ArrowArray normalized{};
    text.clear();
    try {
      const uint64_t needed = detail::interop::NormalizeArray(&schema, &normalized_schema, &root, &normalized, {.max_bytes = limit});
      const auto batch = detail::interop::ReadArray(&normalized_schema, &normalized);
      ArrowSchema exported_schema{};
      ArrowArray exported{};
      ExportArray(batch, &exported_schema, &exported);
      const ArrowArray& rows = *exported.children[0];
      const ArrowArray& values = *rows.children[0];
      for (int64_t row = 0; row < rows.length; ++row) {
        const auto* bits = static_cast<const uint8_t*>(rows.buffers[0]);
        const int64_t at = rows.offset + row;
        if (row) text += ' ';
        if (bits && !(bits[at / 8] >> (at % 8) & 1)) {
          text += "null";
          continue;
        }
        Offset ends[2];
        std::memcpy(ends, static_cast<const char*>(rows.buffers[1]) + at * sizeof(Offset), sizeof(ends));
        for (Offset i = ends[0]; i < ends[1]; ++i) {
          const auto* value_offsets = static_cast<const int32_t*>(values.buffers[1]) + values.offset + i;
          text.append(static_cast<const char*>(values.buffers[2]) + value_offsets[0], value_offsets[1] - value_offsets[0]);
        }
      }
      exported.release(&exported);
      exported_schema.release(&exported_schema);
      return needed;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid || error.code() == ErrorCode::ResourceLimit);
      if (normalized.release) normalized.release(&normalized);
      else root.release(&root);
      return {};
    }
  };
  std::string text;
  // Lists 20 to 22: 4 + 3 + 1 new offsets, and six strings of one byte with seven offsets and one byte of a bitmap.
  const uint64_t needed = 8 * sizeof(Offset) + 1 + 7 * 4 + 6;
  CHECK(convert(20, 3, needed, text) == needed && text == "XY null \\]");
  CHECK(!convert(20, 3, needed - 1, text));
  // Nothing is before the first list, so the offsets stay.
  CHECK(convert(0, 3, 1 + 7 * 4 + 6, text) == 1u + 7 * 4 + 6 && text == "01 23 45");
  // Two items are before the lists 1 to 39. It costs less to convert them than to write forty offsets.
  CHECK(convert(1, 39, 1000, text) == 80u / 8 + 1 + 81 * 4 + 80 && text.starts_with("23 45 67") && text.ends_with("|} ~\x7f"));
  // No rows need no items, wherever they are.
  CHECK(convert(40, 0, 1000, text) == sizeof(Offset) + 1 + 4 && text.empty());
  // An offset between the first and the last that is out of order, too low or too high.
  for (const Offset wrong : {Offset{39}, Offset{0}, Offset{-1}, Offset{70}, std::numeric_limits<Offset>::min(), std::numeric_limits<Offset>::max()}) {
    set_offset(21, wrong);
    CHECK(!convert(20, 3, 1000, text));
  }
  normalized_schema.release(&normalized_schema);
}

// Where a row starts whose bytes, counted in bits, do not fit into 64 bits. Nothing may be read there, and the caller keeps
// the array.
void ImpossibleOffsetsAreRejected() {
  const uint8_t valid[1] = {0xff};
  const int64_t offsets[2] = {0, 0};
  const uint8_t views[16] = {};
  const int64_t no_sizes[1] = {0};
  const auto rejects = [&](const char* format, bool pair, int64_t offset, int64_t length, int64_t child_length, bool nested) {
    ArrowSchema key{"vu", "key", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema value{"vu", "value", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* pair_fields[2] = {&key, &value};
    ArrowSchema entries{"+s", "entries", nullptr, 0, 2, pair_fields, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* items[1] = {pair ? &entries : &value};
    ArrowSchema column{format, "v", nullptr, ARROW_FLAG_NULLABLE, 1, items, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* inner[1] = {&column};
    ArrowSchema outer{"+s", "r", nullptr, ARROW_FLAG_NULLABLE, 1, inner, nullptr, NoSchemaRelease, nullptr};
    ArrowSchema* columns[1] = {nested ? &outer : &column};
    ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};

    const void* view_buffers[3] = {nullptr, views, no_sizes};
    ArrowArray keys{child_length, 0, 0, 3, 0, view_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
    ArrowArray values = keys;
    ArrowArray* pair_arrays[2] = {&keys, &values};
    const void* bitmap[1] = {valid};
    ArrowArray entry_array{child_length, 0, 0, 1, 2, bitmap, pair_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    ArrowArray* item_arrays[1] = {pair ? &entry_array : &values};
    const void* list_buffers[2] = {valid, offsets};
    const bool has_offsets = format[1] == 'l' || format[1] == 'L' || format[1] == 'm';
    ArrowArray array{length, -1, offset, has_offsets ? 2 : 1, 1, list_buffers, item_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    ArrowArray* inner_arrays[1] = {&array};
    // The rows of the outer record start at the same place.
    ArrowArray outer_array{length, -1, offset, 1, 1, bitmap, inner_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    if (nested) {
      array.offset = 0;
      array.length = offset + length;
    }
    ArrowArray* column_arrays[1] = {nested ? &outer_array : &array};
    const void* no_nulls[1] = {nullptr};
    ArrowArray root{length, 0, 0, 1, 1, no_nulls, column_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
    bool invalid = false;
    try {
      (void)ImportArray(&schema, &root);
    } catch (const EngineError& error) {
      invalid = error.code() == ErrorCode::Invalid;
    }
    CHECK(invalid && root.release && array.release && values.release && schema.release);
  };
  // The second and the third are just too large for offsets of 32 and of 64 bits.
  for (const int64_t offset : {int64_t{1} << 61, INT64_MAX / 32 + 1, INT64_MAX / 64 + 1, INT64_MAX / 4, INT64_MAX - 1}) {
    for (const int64_t length : {0, 1}) {
      if (offset != INT64_MAX / 64 + 1) {
        rejects("+l", false, offset, length, 0, false);
        rejects("+m", true, offset, length, 0, false);
      }
      rejects("+L", false, offset, length, 0, false);
    }
    // These have no offsets. Their values do not fit.
    for (const bool nested : {false, true}) {
      rejects("+s", false, offset, 1, INT64_MAX, nested);
      rejects("+w:1", false, offset, 1, INT64_MAX, nested);
    }
  }
}

// The import takes the last offset of a text for the end of its values. In a slice, that offset may not lie beyond the last
// one of the whole array, also in records and lists.
template <class Offset>
void TextsOfSlicesEndWithTheirArray() {
  constexpr int32_t kRows = 1000, kFirst = 100, kSlice = 400;
  std::vector<Offset> offsets(kRows + 1);
  std::iota(offsets.begin(), offsets.end(), Offset{0});
  std::vector<int32_t> item_offsets(kRows + 1);
  std::iota(item_offsets.begin(), item_offsets.end(), 0);
  const std::vector<char> text(kRows, 'x');
  const std::vector<int8_t> codes(kRows, 0);
  const void* none[1] = {nullptr};
  const void* text_buffers[3] = {nullptr, offsets.data(), text.data()};
  const void* word_buffers[3] = {nullptr, item_offsets.data(), text.data()};
  const void* code_buffers[2] = {nullptr, codes.data()};
  const void* list_buffers[2] = {nullptr, item_offsets.data()};
  const bool large = sizeof(Offset) == 8;
  enum class Kind { Record, RecordWithDictionary, List, ListOfRecords, FixedSizeList, FixedSizeListOfRecords, Map };
  for (const auto kind : {Kind::Record, Kind::RecordWithDictionary, Kind::List, Kind::ListOfRecords, Kind::FixedSizeList, Kind::FixedSizeListOfRecords, Kind::Map}) {
    const auto imports = [&](const char* format) {
      ArrowSchema word{"u", "", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
      ArrowSchema text_schema{format, "t", nullptr, 0, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
      ArrowSchema code_schema{"c", "c", nullptr, 0, 0, nullptr, &word, NoSchemaRelease, nullptr};
      ArrowSchema* fields[2] = {&text_schema, &code_schema};
      ArrowSchema record{"+s", "r", nullptr, 0, kind == Kind::Record ? 1 : 2, fields, nullptr, NoSchemaRelease, nullptr};
      ArrowSchema* items[1] = {kind == Kind::List || kind == Kind::FixedSizeList ? &text_schema : &record};
      const bool fixed = kind == Kind::FixedSizeList || kind == Kind::FixedSizeListOfRecords;
      ArrowSchema list{fixed ? "+w:1" : kind == Kind::Map ? "+m" : "+l", "l", nullptr, 0, 1, items, nullptr, NoSchemaRelease, nullptr};
      const bool is_record = kind == Kind::Record || kind == Kind::RecordWithDictionary;
      ArrowSchema* columns[1] = {is_record ? &record : &list};
      ArrowSchema schema{"+s", "", nullptr, 0, 1, columns, nullptr, NoSchemaRelease, nullptr};

      ArrowArray words{1, 0, 0, 3, 0, word_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
      ArrowArray texts{kRows, 0, 0, 3, 0, text_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
      ArrowArray codes_array{kRows, 0, 0, 2, 0, code_buffers, nullptr, &words, NoArrayRelease, nullptr};
      ArrowArray* field_arrays[2] = {&texts, &codes_array};
      ArrowArray records{kRows, 0, 0, 1, record.n_children, none, field_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
      ArrowArray* item_arrays[1] = {items[0] == &record ? &records : &texts};
      ArrowArray lists{kSlice, 0, kFirst, fixed ? 1 : 2, 1, fixed ? none : list_buffers, item_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
      if (is_record) {
        records.offset = kFirst;
        records.length = kSlice;
      }
      ArrowArray* column_arrays[1] = {is_record ? &records : &lists};
      ArrowArray root{kSlice, 0, 0, 1, 1, none, column_arrays, nullptr, FixedSizeLists::ReleaseTree, nullptr};
      try {
        CHECK(ImportArray(&schema, &root).num_rows() == kSlice);
        return true;
      } catch (const EngineError& e) {
        CHECK(e.code() == ErrorCode::Invalid && root.release && texts.release);
        return false;
      }
    };
    for (const char* format : {large ? "U" : "u", large ? "Z" : "z"}) {
      CHECK(imports(format));
      const auto good = std::exchange(offsets[kFirst + kSlice], Offset{1} << 30);
      CHECK(!imports(format));
      offsets[kFirst + kSlice] = good;
    }
  }
}

// A cancel is seen before each array, and while the offsets of a long one are written.
void FixedSizeListsStopOnACancel() {
  FixedSizeLists in;
  in.schema.format = "+w:0";
  in.array.offset = in.array.null_count = 0;
  in.array.length = 100'000;
  in.row_buffers[0] = nullptr;
  ArrowSchema normalized_schema{};
  detail::interop::NormalizeSchema(&in.schema, &normalized_schema);
  for (const int allowed : {0, 1}) {
    int looks = 0;
    ArrowArray normalized{};
    bool cancelled = false;
    try {
      (void)detail::interop::NormalizeArray(&in.schema, &normalized_schema, &in.array, &normalized,
                                            {.cancelled = [&] { return looks++ == allowed; }});
    } catch (const EngineError& e) {
      cancelled = e.code() == ErrorCode::Cancelled;
    }
    CHECK(cancelled && in.array.release && !normalized.release);
  }
  normalized_schema.release(&normalized_schema);
}

void WrongFixedSizeLists() {
  const auto rejects = [](auto change, std::string_view message) {
    FixedSizeLists in;
    change(in);
    std::string error;
    try {
      (void)ImportArray(&in.schema, &in.array);
    } catch (const EngineError& e) {
      if (e.code() == ErrorCode::Invalid) error = e.what();
    }
    CHECK(error.find(message) != std::string::npos);
    CHECK(in.array.release && in.schema.release);
  };
  rejects([](auto& in) { in.items.length = 35; }, "fewer items than its rows need");
  rejects([](auto& in) { in.schema.format = "+w:4"; }, "fewer items than its rows need");
  rejects([](auto& in) { in.array.offset = INT64_MAX / 2; }, "fewer items than its rows need");
  rejects([](auto& in) { in.array.offset = -1; }, "negative or overflowing length or offset");
  rejects([](auto& in) { in.schema.format = "+w:-1"; }, "invalid size of a fixed-size list");
  rejects([](auto& in) { in.schema.format = "+w:3x"; }, "invalid size of a fixed-size list");
  rejects([](auto& in) { in.schema.format = "+w:"; }, "invalid size of a fixed-size list");
  rejects([](auto& in) { in.schema.n_children = 0; }, "needs one child");
  rejects([](auto& in) { in.array.n_children = 0; }, "missing or released child");
  rejects([](auto& in) { in.items.release = nullptr; }, "missing or released child");
  rejects([](auto& in) { in.array.n_buffers = 2; }, "needs one buffer");
  // Offsets of 32 bits cannot count these items.
  rejects([](auto& in) {
    in.array.offset = in.array.null_count = 0;
    in.array.length = 715'827'883;
    in.items.length = in.array.length * 3;
  }, "use batches with fewer rows");
}

void MapDictionaryKeyNullability() {
  // Dictionary values: ["k1", "k2", null] with nullable dictionary schema.
  static const int32_t dict_offsets[4] = {0, 2, 4, 4};
  static const char dict_data[] = "k1k2";
  static const uint8_t dict_valid[1] = {0b011};  // index 0 and 1 valid, index 2 null
  const void* dict_buffers[3] = {dict_valid, dict_offsets, dict_data};
  ArrowArray dict_values{3, 1, 0, 3, 0, dict_buffers, nullptr, nullptr, NoArrayRelease, nullptr};

  // Case 1: Map with non-nullable dictionary key referencing only non-null entries [0, 1].
  static const int32_t ok_key_idx[2] = {0, 1};
  const void* ok_key_buffers[2] = {nullptr, ok_key_idx};
  ArrowArray ok_key_arr{2, 0, 0, 2, 0, ok_key_buffers, nullptr, &dict_values, NoArrayRelease, nullptr};
  static const int32_t map_vals[2] = {10, 20};
  const void* val_buffers[2] = {nullptr, map_vals};
  ArrowArray val_arr{2, 0, 0, 2, 0, val_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* entry_children[2] = {&ok_key_arr, &val_arr};
  const void* struct_buffers[1] = {nullptr};
  ArrowArray entries_arr{2, 0, 0, 1, 2, struct_buffers, entry_children, nullptr, NoArrayRelease, nullptr};
  static const int32_t map_offsets[2] = {0, 2};
  const void* map_buffers[2] = {nullptr, map_offsets};
  ArrowArray* map_children[1] = {&entries_arr};
  ArrowArray map_arr{1, 0, 0, 2, 1, map_buffers, map_children, nullptr, NoArrayRelease, nullptr};

  ArrowSchema dict_val_schema{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema key_schema{"i", "key", nullptr, 0, 0, nullptr, &dict_val_schema, NoSchemaRelease, nullptr};
  ArrowSchema val_schema{"i", "value", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* entry_schemas[2] = {&key_schema, &val_schema};
  ArrowSchema entries_schema{"+s", "entries", nullptr, 0, 2, entry_schemas, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema* map_child_schemas[1] = {&entries_schema};
  ArrowSchema map_schema{"+m", "m", nullptr, ARROW_FLAG_NULLABLE, 1, map_child_schemas, nullptr, NoSchemaRelease,
                         nullptr};

  const auto batch = ImportArray(&map_schema, &map_arr);
  CHECK(batch.num_rows() == 1);
  CHECK(batch.schema().fields[0].type == Type::Map(Type::Utf8, Type::Int32));
  CHECK(!batch.schema().fields[0].type.key_field().nullable);
  ArrowSchema exported_schema{};
  ArrowArray exported_array{};
  ExportArray(batch, &exported_schema, &exported_array);
  CHECK(!(exported_schema.children[0]->children[0]->children[0]->flags & ARROW_FLAG_NULLABLE));
  exported_array.release(&exported_array);
  exported_schema.release(&exported_schema);

  // Case 2: Same schema, but a key index selects the null dictionary value -> rejected with Invalid.
  static const int32_t bad_key_idx[2] = {0, 2};
  const void* bad_key_buffers[2] = {nullptr, bad_key_idx};
  ArrowArray bad_dict_values{3, 1, 0, 3, 0, dict_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray bad_key_arr{2, 0, 0, 2, 0, bad_key_buffers, nullptr, &bad_dict_values, NoArrayRelease, nullptr};
  ArrowArray bad_val_arr{2, 0, 0, 2, 0, val_buffers, nullptr, nullptr, NoArrayRelease, nullptr};
  ArrowArray* bad_entry_children[2] = {&bad_key_arr, &bad_val_arr};
  ArrowArray bad_entries_arr{2, 0, 0, 1, 2, struct_buffers, bad_entry_children, nullptr, NoArrayRelease, nullptr};
  ArrowArray* bad_map_children[1] = {&bad_entries_arr};
  ArrowArray bad_map_arr{1, 0, 0, 2, 1, map_buffers, bad_map_children, nullptr, NoArrayRelease, nullptr};
  bool rejected = false;
  try {
    (void)ImportArray(&map_schema, &bad_map_arr);
  } catch (const EngineError& e) {
    rejected = e.code() == ErrorCode::Invalid;
  }
  CHECK(rejected && bad_map_arr.release);

  // Case 3: Non-map dictionary field still propagates nullability from its dictionary values.
  ArrowSchema* plain_fields[1] = {&key_schema};
  ArrowSchema plain_struct{"+s", "", nullptr, 0, 1, plain_fields, nullptr, NoSchemaRelease, nullptr};
  ArrowSchema norm_plain{};
  detail::interop::NormalizeSchema(&plain_struct, &norm_plain);
  CHECK((norm_plain.children[0]->flags & ARROW_FLAG_NULLABLE) != 0);
  norm_plain.release(&norm_plain);
}

void RegisteredDictionaryScanAllocationFailureAndRootValidation() {
  using detail::interop::CaptureRegisteredScan;
  using detail::interop::ForeignBatches;

  static const int32_t dict_offsets[3] = {0, 1, 2};
  static const char dict_bytes[2] = {'a', 'b'};
  static const int8_t idx_vals[3] = {0, 1, 0};

  auto make_batches = [&](std::atomic<int>& releases, int64_t root_null_count, bool attach_root_dict) {
    struct Owned {
      std::atomic<int>* releases;
      ArrowSchema dict_schema;
      ArrowSchema col_schema;
      ArrowSchema* col_ptrs[1];
      ArrowArray dict_arr;
      ArrowArray col_arr;
      ArrowArray* child_ptrs[1];
      const void* dict_bufs[3];
      const void* idx_bufs[2];
      const void* root_bufs[1];
      ArrowArray extra_dict;
    };
    auto* state = new Owned{};
    state->releases = &releases;
    state->dict_bufs[0] = nullptr;
    state->dict_bufs[1] = dict_offsets;
    state->dict_bufs[2] = dict_bytes;
    state->idx_bufs[0] = nullptr;
    state->idx_bufs[1] = idx_vals;
    state->root_bufs[0] = nullptr;
    state->dict_schema = {"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, NoSchemaRelease, nullptr};
    state->col_schema = {"c", "k", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, &state->dict_schema, NoSchemaRelease, nullptr};
    state->col_ptrs[0] = &state->col_schema;
    state->dict_arr = {2, 0, 0, 3, 0, state->dict_bufs, nullptr, nullptr, NoArrayRelease, nullptr};
    state->col_arr = {3, 0, 0, 2, 0, state->idx_bufs, nullptr, &state->dict_arr, NoArrayRelease, nullptr};
    state->child_ptrs[0] = &state->col_arr;
    state->extra_dict = {1, 0, 0, 3, 0, state->dict_bufs, nullptr, nullptr, NoArrayRelease, nullptr};

    auto batches = std::make_shared<ForeignBatches>();
    batches->places = {0};
    batches->schema.value = {"+s", "", nullptr, 0, 1, state->col_ptrs, nullptr,
                             [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
    batches->arrays.push_back(ArrowArray{
        3, root_null_count, 0, 1, 1, state->root_bufs, state->child_ptrs,
        attach_root_dict ? &state->extra_dict : nullptr,
        [](ArrowArray* a) {
          a->release = nullptr;
          auto* st = static_cast<Owned*>(a->private_data);
          st->releases->fetch_add(1, std::memory_order_relaxed);
          delete st;
        },
        state});
    return batches;
  };

  const Schema schema{{{"k", Type::Utf8, true, {}}}, {}};

  // 1. All-dictionary root array with invalid null_count (-2) or unexpected root dictionary must be rejected.
  {
    std::atomic<int> rel_bad_null{0};
    bool rejected = false;
    try {
      (void)CaptureRegisteredScan(make_batches(rel_bad_null, -2, false), schema);
    } catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid;
    }
    CHECK(rejected && rel_bad_null.load() == 1);

    std::atomic<int> rel_bad_dict{0};
    bool rejected_dict = false;
    try {
      (void)CaptureRegisteredScan(make_batches(rel_bad_dict, 0, true), schema);
    } catch (const EngineError& e) {
      rejected_dict = e.code() == ErrorCode::NotImplemented;
    }
    CHECK(rejected_dict && rel_bad_dict.load() == 1);
  }

  // 2. Allocation failure inside open() must never release the registered batches early or double-free them.
  std::atomic<int> releases{0};
  {
    auto scan = CaptureRegisteredScan(make_batches(releases, 0, false), schema);
    CHECK(releases.load() == 0);
    // SomeRows calls table_->look -> table_->open synchronously on this thread, so FailOneNewAfter
    // deterministically exercises std::bad_alloc at every allocation inside open().
    const std::array<uint64_t, 1> begins{0};
    const std::vector<bool> wanted{true};
    for (int step = 0; step < 8; ++step) {
      FailOneNewAfter(step);
      try {
        (void)scan->plan->SomeRows(wanted, begins, 1);
      } catch (const std::bad_alloc&) {
      }
      FailNewAfter(-1);
      CHECK(releases.load() == 0);
    }
    // Subsequent normal query still succeeds cleanly.
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    const auto out = detail::QueryAccess::Make(session, std::make_shared<detail::Input>(scan->plan)).Collect();
    CHECK(out.num_rows() == 3);
    CHECK(releases.load() == 0);
  }
  CHECK(releases.load() == 1);
}
}  // namespace converted

int main() {
  converted::InlineViews();
  converted::OneByteViewTail();
  converted::ImportsAndRejects();
  converted::ConvertedSourcesReleaseEarly();
  converted::NestedNormalizationAndRollback();
  converted::IndexesThatNoRowShows();
  converted::FixedSizeListsBecomeLists();
  converted::EmptyFixedSizeLists();
  converted::FixedSizeListsConvertTheirItems();
  converted::SlicesOfRecordsConvertTheirValues();
  converted::SlicesOfListsConvertTheirItems<int32_t>();
  converted::SlicesOfListsConvertTheirItems<int64_t>();
  converted::ImpossibleOffsetsAreRejected();
  converted::TextsOfSlicesEndWithTheirArray<int32_t>();
  converted::TextsOfSlicesEndWithTheirArray<int64_t>();
  converted::FixedSizeListsStopOnACancel();
  converted::WrongFixedSizeLists();
  converted::MapDictionaryKeyNullability();
  converted::RegisteredDictionaryScanAllocationFailureAndRootValidation();
  try { RUN(TypeValueSemantics()); RUN(MapSlice()); RUN(ReplayEmptyListStream()); RUN(NestedListSlices()); RUN(ImportAndExport()); RUN(TimestampArrays()); RUN(DateArrays()); RUN(StringSlices<int32_t>(false)); RUN(StringSlices<int32_t>(true)); RUN(StringSlices<int64_t>(false)); RUN(StringSlices<int64_t>(true)); RUN(RejectedOwnership()); RUN(Streams()); RUN(SelectedColumns()); RUN(AColumnThatCannotBeRead()); RUN(NoTypeIsDescribedWithoutAnEnd()); RUN(ThreadsCheckTheRowsThatTheyHandOn()); RUN(EachPartOfAStreamIsReleasedOnce()); RUN(ReleaseOfABatchReadsTheStream()); RUN(ReplayEmptyLargeStream()); RUN(PrimitiveAndEmpty());
        RUN(ArrowGroupKeys()); RUN(LargeDictionariesNeedRows()); RUN(AnEmptyDictionaryReplacesTheLast()); RUN(KeptDictionariesAreReleased()); RUN(AliasesAndChildMove()); RUN(MetadataAndNames()); RUN(FailedStreamImportAndClose()); RUN(AllocationRollback()); RUN(ErrorMapping());
        RUN(CancelDuringForeignCall()); RUN(CancelAfterForeignCallReturns()); RUN(ReleaseCallbackCancels()); RUN(ThrowingReleaseIsContained()); RUN(PrivateSinkStorageDoesNotExport());
        RUN(SortReleasesForeignInputOutsidePublication()); RUN(LimitReleasesForeignInputOutsidePublication()); }
  catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
