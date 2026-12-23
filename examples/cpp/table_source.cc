// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <vector>

using namespace quixote;

// One batch in Arrow's C layout. It owns the values until Quixote releases it.
struct EventBatch {
  std::vector<std::vector<int64_t>> values;
  std::vector<const void*> buffers;
  std::vector<ArrowArray> columns;
  std::vector<ArrowArray*> pointers;
  const void* no_nulls = nullptr;
};

// Events 0 to 99. A real source would ask a service or read a file here.
class EventSource : public BatchSource {
 public:
  EventSource(Schema schema, const ScanRequest& request)
      : schema_(std::move(schema)), columns_(request.columns) {
    // Leave out events that cannot pass the filter. Quixote applies it anyway.
    for (const auto& range : request.ranges) {
      if (range.column == 0 && range.min) row_ = std::clamp<int64_t>(*range.min, 0, 100);
    }
  }
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override {
    if (row_ == 100) return std::nullopt;
    const auto rows = std::min<int64_t>(50, 100 - row_);
    auto batch = std::make_unique<EventBatch>();
    std::vector<ArrowSchema> fields;
    for (const auto column : columns_) {
      auto& values = batch->values.emplace_back();
      for (int64_t i = 0; i < rows; ++i) values.push_back(column == 0 ? row_ + i : (row_ + i) * 10);
      batch->buffers.insert(batch->buffers.end(), {nullptr, values.data()});
      fields.push_back({"l", column == 0 ? "id" : "n", nullptr, 0, 0, nullptr, nullptr,
                        [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr});
    }
    std::vector<ArrowSchema*> field_pointers;
    for (std::size_t i = 0; i < columns_.size(); ++i) {
      batch->columns.push_back({rows, 0, 0, 2, 0, &batch->buffers[2 * i], nullptr, nullptr,
                                [](ArrowArray* a) noexcept { a->release = nullptr; }, nullptr});
      field_pointers.push_back(&fields[i]);
    }
    for (auto& column : batch->columns) batch->pointers.push_back(&column);
    const auto width = static_cast<int64_t>(columns_.size());
    ArrowSchema schema{"+s", "", nullptr, 0, width, field_pointers.data(), nullptr,
                       [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr};
    ArrowArray array{rows, 0, 0, 1, width, &batch->no_nulls, batch->pointers.data(), nullptr,
                     [](ArrowArray* a) noexcept {
                       delete static_cast<EventBatch*>(a->private_data);
                       a->release = nullptr;
                     }, batch.get()};
    batch.release();
    row_ += rows;
    try {
      return ImportArray(&schema, &array);
    } catch (...) {
      // A failed import leaves both structs with the caller.
      if (array.release) array.release(&array);
      if (schema.release) schema.release(&schema);
      throw;
    }
  }

  // Next() never blocks here. A source that waits must make Next() return.
  void RequestCancel() noexcept override {}

 private:
  Schema schema_;
  std::vector<std::size_t> columns_;
  int64_t row_ = 0;
};

int main() {
  const Schema events{{{"id", Type::Int64, false, {}}, {"n", Type::Int64, false, {}}}, {}};
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  session.RegisterQuery("events", session.FromSource(events, [events](const ScanRequest& request) {
    Schema schema{{}, events.metadata};
    for (const auto column : request.columns) schema.fields.push_back(events.fields[column]);
    return std::make_shared<EventSource>(std::move(schema), request);
  }));

  for (const auto* sql : {"SELECT count(*) AS events FROM events WHERE id >= 95",
                          "SELECT max(n) AS largest FROM events"}) {
    const auto result = session.Sql(sql).Collect();
    ArrowSchema schema{};
    ArrowArray array{};
    ExportArray(result.batches().front(), &schema, &array);
    std::cout << schema.children[0]->name << '='
              << static_cast<const int64_t*>(array.children[0]->buffers[1])[array.children[0]->offset] << '\n';
    array.release(&array);
    schema.release(&schema);
  }
}
