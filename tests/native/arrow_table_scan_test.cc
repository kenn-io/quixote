// SPDX-License-Identifier: MIT
// Reads a table of the application that is in memory with several threads at once. The answers for tables of PyArrow and
// Polars are in tests/python/test_arrow_scan.py.
#include <atomic>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "check.h"
#include "interchange/table_scan.h"
#include "quixote/interchange.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "sql/cardinality.h"
#include "test_platform.h"

using namespace quixote;
namespace interop = quixote::detail::interop;

namespace {
// Batches of these sizes with the number of the row, twice of it, and a text.
struct Host {
  Host(Session& session, std::vector<uint64_t> sizes) : sizes(std::move(sizes)) {
    uint64_t begin = 0;
    for (const auto size : this->sizes) {
      auto part = session.Sql("SELECT range AS id, range * 2 AS twice, 'text ' || range::VARCHAR AS text FROM range(" + std::to_string(begin) + ", " +
                              std::to_string(begin + size) + ")").Collect();
      schema = part.schema();
      parts.push_back(std::move(part));
      begin += size;
    }
    rows = begin;
  }
  std::shared_ptr<const interop::TableInMemory> Table() {
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = schema;
    table->rows = rows + wrong_rows;
    table->open = [this](std::span<const size_t> columns) {
      ++opened;
      asked = {columns.begin(), columns.end()};
      if (fails) throw EngineError(ErrorCode::IO, "the host has no table");
      auto out = std::make_shared<interop::ForeignBatches>();
      out->places = asked;
      for (const auto& part : parts)
        for (const auto& batch : part.batches()) {
          interop::Owned<ArrowSchema> each;
          ExportArray(batch, &each.value, &out->arrays.emplace_back());
          if (!out->schema.value.release) each.MoveTo(&out->schema.value);
        }
      return out;
    };
    return table;
  }
  std::vector<uint64_t> sizes;
  std::vector<quixote::Table> parts;
  Schema schema;
  uint64_t rows = 0, wrong_rows = 0;
  std::atomic<int> opened{0};
  std::vector<size_t> asked;
  bool fails = false;
};

int64_t Number(const Table& table, size_t column = 0) {
  CHECK(table.num_rows() == 1);
  for (const auto& batch : table.batches()) {
    if (!batch.num_rows()) continue;
    const auto& value = detail::Columns(batch)[column];
    return reinterpret_cast<const int64_t*>(value.values.data())[value.offset];
  }
  return -1;
}

void ManyThreads(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  for (const auto& sizes : std::vector<std::vector<uint64_t>>{{100'000}, {1, 0, 40'000, 3, 32'768, 32'769}, std::vector<uint64_t>(300, 101)}) {
    Host host(session, sizes);
    const auto rows = static_cast<int64_t>(host.rows);
    const auto table = interop::ScanTable(session, host.Table());
    session.RegisterQuery("t", table);
    for (int run = 0; run < 3; ++run) {
      CHECK(Number(session.Sql("SELECT sum(twice)::BIGINT AS s FROM t").Collect()) == rows * (rows - 1));
      CHECK((host.asked == std::vector<size_t>{1}));
      CHECK(Number(session.Sql("SELECT sum(id)::BIGINT AS s FROM t WHERE text = 'text 77'").Collect()) == 77);
      CHECK((host.asked == std::vector<size_t>{2, 0}));
    }
    const auto before = host.opened.load();
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM t").Collect()) == rows);
    CHECK(host.opened == before);  // It says how many rows it has.
    const auto all = table.Collect();
    int64_t next = 0;
    for (const auto& batch : all.batches()) {
      const auto& id = detail::Columns(batch)[0];
      for (uint64_t row = 0; row < batch.num_rows(); ++row) CHECK(reinterpret_cast<const int64_t*>(id.values.data())[id.offset + row] == next++);
    }
    CHECK(next == rows);
  }
}

void Failures(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 256 << 20);
  const auto error = [](const Query& query) {
    try {
      (void)query.Collect();
    } catch (const EngineError& e) {
      return std::string(e.what());
    }
    return std::string();
  };
  Host host(session, {50'000, 50'000});
  const auto sum = [&] {
    session.RegisterQuery("t", interop::ScanTable(session, host.Table()));
    return session.Sql("SELECT sum(id) AS s FROM t");
  };
  host.wrong_rows = 1;
  CHECK(error(sum()).find("another number of rows") != std::string::npos);
  host.wrong_rows = 0;
  host.fails = true;
  for (int run = 0; run < 50; ++run) {
    const auto before = host.opened.load();
    CHECK(error(sum()) == "the host has no table");
    CHECK(host.opened == before + 1);  // No other thread asks again.
  }
  host.fails = false;
  CHECK(error(sum()).empty());
  // A LIMIT ends the query while other threads still read.
  for (int run = 0; run < 20; ++run) CHECK(interop::ScanTable(session, host.Table()).Limit(3).Collect().num_rows() == 3);
}
// Values that lead out of their buffers, in a row that the condition drops. Each buffer has just the size that it needs.
struct Damaged {
  static constexpr int32_t kRows = 1000, kBad = 700;
  enum class Kind { FarOffset, NegativeOffset, FallingOffset, FarIndex, NegativeIndex, FarView, LongView };

  explicit Damaged(Kind kind) : dictionary(kind == Kind::FarIndex || kind == Kind::NegativeIndex), view(kind == Kind::FarView || kind == Kind::LongView) {
    for (int32_t i = 0; i < kRows; ++i) {
      ids.push_back(i);
      offsets.push_back(i * 2);
      indexes.push_back(static_cast<int8_t>(i % 2));
      views.insert(views.end(), {14, 0, 0, (i % 50) * 14});  // The length, four bytes of the text, a buffer and a place in it.
    }
    offsets.push_back(kRows * 2);
    text.assign(kRows * 2, 'x');
    switch (kind) {
      case Kind::FarOffset: offsets[kBad] = 1 << 30; break;
      case Kind::NegativeOffset: offsets[kBad] = -(1 << 30); break;
      case Kind::FallingOffset: offsets[kBad] = 3; break;
      case Kind::FarIndex: indexes[kBad] = 100; break;
      case Kind::NegativeIndex: indexes[kBad] = -100; break;
      case Kind::FarView: views[kBad * 4 + 2] = 1000; break;
      case Kind::LongView: views[kBad * 4] = 1 << 30; break;
    }
  }
  std::shared_ptr<const interop::TableInMemory> Table() {
    auto table = std::make_shared<interop::TableInMemory>();
    table->schema = {{Field{"id", Type::Int64, true, {}}, Field{"t", Type::Utf8, true, {}}}, {}};
    table->rows = kRows;
    table->open = [this](std::span<const size_t> columns) { return Batches(columns); };
    table->look = [this](std::span<const size_t> columns, uint64_t, uint64_t) { return Batches(columns); };
    return table;
  }

 private:
  static void Drop(ArrowArray* array) { array->release = nullptr; }
  static void DropSchema(ArrowSchema* schema) { schema->release = nullptr; }
  std::shared_ptr<const interop::ForeignBatches> Batches(std::span<const size_t> columns) {
    auto out = std::make_shared<interop::ForeignBatches>();
    out->places = {columns.begin(), columns.end()};
    out->schema.value = root_schema;
    out->arrays.push_back(root);
    return out;
  }

  bool dictionary, view;
  std::vector<int64_t> ids;
  std::vector<int32_t> offsets, views;
  std::vector<int8_t> indexes;
  std::vector<char> text;
  std::vector<int32_t> word_offsets{0, 1, 2};
  int64_t text_size = kRows * 2;
  const void* id_buffers[2] = {nullptr, nullptr};
  const void* text_buffers[4] = {};
  const void* word_buffers[3] = {};
  const void* root_buffers[1] = {nullptr};
  ArrowSchema word_schema{"u", "", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema id_schema{"l", "id", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema text_schema{"u", "t", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr, DropSchema, nullptr};
  ArrowSchema* fields[2] = {&id_schema, &text_schema};
  ArrowSchema root_schema{"+s", "", nullptr, 0, 2, fields, nullptr, DropSchema, nullptr};
  ArrowArray words{2, 0, 0, 3, 0, word_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray id_array{kRows, 0, 0, 2, 0, id_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray text_array{kRows, 0, 0, 3, 0, text_buffers, nullptr, nullptr, Drop, nullptr};
  ArrowArray* children[2] = {&id_array, &text_array};
  ArrowArray root{kRows, 0, 0, 1, 2, root_buffers, children, nullptr, Drop, nullptr};

 public:
  void Bind() {
    id_buffers[1] = ids.data();
    word_buffers[1] = word_offsets.data();
    word_buffers[2] = text.data();
    if (dictionary) {
      text_schema.format = "c";
      text_schema.dictionary = &word_schema;
      text_array.dictionary = &words;
      text_array.n_buffers = 2;
      text_buffers[1] = indexes.data();
    } else if (view) {
      text_schema.format = "vu";
      text_array.n_buffers = 4;
      text_buffers[1] = views.data();
      text_buffers[2] = text.data();
      text_buffers[3] = &text_size;
    } else {
      text_buffers[1] = offsets.data();
      text_buffers[2] = text.data();
    }
  }
};

void DamageInDroppedRows(const std::shared_ptr<Runtime>& runtime) {
  using Kind = Damaged::Kind;
  Session session(runtime, 256 << 20);
  const auto old = sql::RowsWorthALook().exchange(1);  // The planner looks at the rows of these small tables too.
  for (const auto kind : {Kind::FarOffset, Kind::NegativeOffset, Kind::FallingOffset, Kind::FarIndex, Kind::NegativeIndex, Kind::FarView, Kind::LongView}) {
    Damaged host(kind);
    host.Bind();
    session.RegisterQuery("t", interop::ScanTable(session, host.Table()));
    const auto invalid = [&](const char* sql) {
      try {
        (void)session.Sql(sql).Collect();
      } catch (const EngineError& e) {
        return e.code() == ErrorCode::Invalid;
      }
      return false;
    };
    // Other rows of the batch pass, so its texts are read, and all of them are checked first.
    CHECK(invalid("SELECT max(t) FROM t WHERE id <> 700"));
    CHECK(invalid("SELECT count(*) FROM t WHERE t = 'xx'"));
    CHECK(invalid("SELECT count(*) FROM t a JOIN t b ON a.id = b.id WHERE b.t = 'xx' AND a.id <> 700"));
    // No row passes, or nobody asks for the texts.
    CHECK(session.Sql("SELECT t FROM t WHERE id < 0").Collect().num_rows() == 0);
    CHECK(Number(session.Sql("SELECT count(*) AS n FROM t WHERE id <> 700").Collect()) == Damaged::kRows - 1);
  }
  sql::RowsWorthALook() = old;
}
}  // namespace

int main() {
  const auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  try {
    RUN(ManyThreads(runtime));
    RUN(Failures(runtime));
    RUN(DamageInDroppedRows(runtime));
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
