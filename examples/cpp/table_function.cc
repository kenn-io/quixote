// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <quixote/table_function.h>
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace quixote;

// Stands for the client of a service that has series of numbers. A real one asks its server.
class Client {
 public:
  // The columns of a series. Abort() ends the wait for the answer.
  Schema Describe(std::string_view series) const {
    if (aborted_) throw std::runtime_error("the request was aborted");
    if (series != "squares" && series != "cubes")
      throw EngineError(ErrorCode::Invalid, "acme_series: 'name' is 'squares' or 'cubes', not '" + std::string(series) + "'");
    Schema schema{{{"n", Type::Int64, false, {}}, {"square", Type::Int64, false, {}}}, {}};
    if (series == "cubes") schema.fields.push_back({"cube", Type::Int64, false, {}});
    return schema;
  }
  void Abort() noexcept { aborted_ = true; }

 private:
  std::atomic<bool> aborted_{false};
};

// Columns of whole numbers in Arrow's C layout. They live until Quixote releases the batch.
struct Numbers {
  explicit Numbers(std::vector<std::vector<int64_t>> values) : columns(std::move(values)), arrays(columns.size()) {
    for (size_t i = 0; i < columns.size(); ++i) {
      arrays[i].buffers[1] = columns[i].data();
      const auto rows = static_cast<int64_t>(columns[i].size());
      arrays[i].array = {rows, 0, 0, 2, 0, arrays[i].buffers, nullptr, nullptr, NoRelease<ArrowArray>, nullptr};
      pointers.push_back(&arrays[i].array);
    }
  }
  template <class T>
  static void NoRelease(T* released) noexcept { released->release = nullptr; }
  struct Column {
    const void* buffers[2]{};  // The first one says which values are null: none are.
    ArrowArray array;
  };
  std::vector<std::vector<int64_t>> columns;
  std::vector<Column> arrays;
  std::vector<ArrowArray*> pointers;
  const void* no_nulls = nullptr;
};

Batch MakeBatch(const Schema& schema, std::vector<std::vector<int64_t>> columns) {
  const auto rows = static_cast<int64_t>(columns.front().size()), width = static_cast<int64_t>(columns.size());
  std::vector<ArrowSchema> fields;
  for (const auto& field : schema.fields)
    fields.push_back({"l", field.name.c_str(), nullptr, 0, 0, nullptr, nullptr, Numbers::NoRelease<ArrowSchema>, nullptr});
  std::vector<ArrowSchema*> field_pointers;
  for (auto& field : fields) field_pointers.push_back(&field);
  ArrowSchema type{"+s", "", nullptr, 0, width, field_pointers.data(), nullptr, Numbers::NoRelease<ArrowSchema>, nullptr};
  auto numbers = std::make_unique<Numbers>(std::move(columns));
  ArrowArray array{rows, 0, 0, 1, width, &numbers->no_nulls, numbers->pointers.data(), nullptr,
                   [](ArrowArray* a) noexcept {
                     delete static_cast<Numbers*>(a->private_data);
                     a->release = nullptr;
                   }, numbers.get()};
  numbers.release();
  try {
    return ImportArray(&type, &array);
  } catch (...) {
    if (array.release) array.release(&array);  // A failed import leaves it with the caller.
    throw;
  }
}

// The rows of one call: n from `start` up to `stop`, and its powers.
class SeriesSource : public BatchSource {
 public:
  SeriesSource(Schema schema, ScanRequest request, int64_t start, int64_t stop)
      : schema_(std::move(schema)), request_(std::move(request)), next_(start), stop_(stop) {
    // Leave out rows that cannot pass the filter. Quixote applies it anyway.
    for (const auto& filter : request_.filters) {
      if (filter.column == 0 && filter.min) next_ = std::max(next_, filter.min->value.as_int64());
    }
  }
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override {
    const auto rows = std::min<int64_t>(1000, stop_ - next_);
    if (rows <= 0) return std::nullopt;
    const auto first = std::exchange(next_, next_ + rows);
    if (request_.columns.empty()) return Batch::WithoutColumns(schema_, static_cast<uint64_t>(rows));  // for count(*)
    std::vector<std::vector<int64_t>> columns;
    for (const auto column : request_.columns) {
      auto& values = columns.emplace_back();
      for (auto n = first; n < next_; ++n) values.push_back(column == 0 ? n : column == 1 ? n * n : n * n * n);
    }
    return MakeBatch(schema_, std::move(columns));
  }

  // Next() never waits here. A source that waits must stop waiting and return.
  void RequestCancel() noexcept override {}

 private:
  Schema schema_;
  ScanRequest request_;
  int64_t next_, stop_;
};

// acme_series(name, stop, start). It runs while a statement is planned. The rows come later, from the source.
Query BindSeries(const BindContext& context, const TableFunctionCall& call) {
  // A call can leave out `start`. That is not the same as NULL, although call["start"] is NULL then.
  for (const std::string name : {"name", "stop", "start"})
    if (call.given(name) && call[name].is_null()) throw EngineError(ErrorCode::Invalid, "acme_series: '" + name + "' cannot be NULL");
  const auto start = call.given("start") ? call["start"].as_int64() : 0;
  if (start < 0) throw EngineError(ErrorCode::Invalid, "acme_series: 'start' cannot be negative");
  const auto stop = call["stop"].as_int64();
  if (stop < 0 || stop > 2'000'000)  // The cube of a larger number would not fit.
    throw EngineError(ErrorCode::Invalid, "acme_series: 'stop' must be from 0 to 2000000, not " + std::to_string(stop));
  Client client;
  // If the statement is cancelled, do not wait for the server any longer.
  const auto on_cancel = context.cancel().OnCancel([&] { client.Abort(); });
  const auto schema = client.Describe(call["name"].as_string());
  return context.session().FromSource(schema, [schema, start, stop](const ScanRequest& request) {
    return std::make_shared<SeriesSource>(request.Project(schema), request, start, stop);
  });
}

void Print(const Session& session, const char* sql) {
  try {
    const auto result = session.Sql(sql).Collect();
    ArrowSchema schema{};
    ArrowArray array{};
    ExportArray(result.batches().front(), &schema, &array);
    const auto& column = *array.children[0];
    std::cout << schema.children[0]->name << '=' << static_cast<const int64_t*>(column.buffers[1])[column.offset] << '\n';
    array.release(&array);
    schema.release(&schema);
  } catch (const EngineError& error) {
    std::cout << error.what() << '\n';
  }
}

int main() {
  Session session(Runtime::Make({2, 1, 64 * 1024 * 1024}), 16 * 1024 * 1024);
  session.RegisterTableFunction("acme_series", {.parameters = {{"name", Type::Utf8},
                                                              {"stop", Type::Int64},
                                                              {"start", Type::Int64, /*optional=*/true}},
                                                .bind = BindSeries});

  Print(session, "SELECT sum(square) AS total FROM acme_series('squares', 100, start => 90) AS t WHERE n >= 95");
  // Both calls are the same, so BindSeries runs once.
  Print(session, "SELECT count(*) AS pairs FROM acme_series('cubes', 10) a "
                 "JOIN acme_series(stop => 5 + 5, name => 'cubes') b ON b.n = a.cube");
  Print(session, "SELECT * FROM acme_series('roots', 10)");
}
