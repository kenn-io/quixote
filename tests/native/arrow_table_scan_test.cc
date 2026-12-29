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
  CHECK(error(sum()) == "the host has no table");
  host.fails = false;
  CHECK(error(sum()).empty());
  // A LIMIT ends the query while other threads still read.
  for (int run = 0; run < 20; ++run) CHECK(interop::ScanTable(session, host.Table()).Limit(3).Collect().num_rows() == 3);
}
}  // namespace

int main() {
  const auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  try {
    RUN(ManyThreads(runtime));
    RUN(Failures(runtime));
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
