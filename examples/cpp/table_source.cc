// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <vector>

using namespace quixote;

// Event 0 to 99 of three sites. A real source would ask a service or read a file here.
struct Event {
  int64_t id;
  std::string site;
};
Event ReadEvent(int64_t id) {
  static const std::string sites[] = {"lima", "oslo", "rome"};
  return {id, sites[id % 3]};
}

// Whether an event can pass the filter of the query. Quixote applies the filter anyway, so
// a source may use less of it than this one, or nothing.
bool CanPass(const Event& event, const ScanRequest& request) {
  for (const auto& filter : request.filters) {
    if (filter.column == 0 && filter.min && event.id < filter.min->value.as_int64()) return false;
    if (filter.column == 0 && filter.max && event.id > filter.max->value.as_int64()) return false;
    if (filter.column == 1 && !filter.one_of.empty() &&
        std::ranges::count(filter.one_of, event.site, &Value::as_string) == 0)
      return false;
  }
  return true;
}

// The columns `id` and `site` of some events in Arrow's C layout. It lives until Quixote
// releases the batch.
struct EventBatch {
  explicit EventBatch(const std::vector<Event>& events) {
    for (const auto& event : events) {
      ids.push_back(event.id);
      sites += event.site;
      ends.push_back(static_cast<int32_t>(sites.size()));
    }
    id_buffers[1] = ids.data();
    site_buffers[1] = ends.data();
    site_buffers[2] = sites.data();
  }
  std::vector<int64_t> ids;
  std::vector<int32_t> ends{0};
  std::string sites;
  // The first buffer of each column says which values are null: here none are.
  const void* id_buffers[2]{};
  const void* site_buffers[3]{};
  const void* no_nulls = nullptr;
  std::vector<ArrowArray> columns;
  std::vector<ArrowArray*> pointers;
};

class EventSource : public BatchSource {
 public:
  EventSource(Schema schema, ScanRequest request, int64_t& sent)
      : schema_(std::move(schema)), request_(std::move(request)), sent_(sent) {}
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override {
    std::vector<Event> events;
    for (; next_ < 100 && events.size() < 50; ++next_) {
      if (auto event = ReadEvent(next_); CanPass(event, request_)) events.push_back(std::move(event));
    }
    if (events.empty()) return std::nullopt;
    sent_ += static_cast<int64_t>(events.size());
    return Export(events);
  }

  // Next() never blocks here. A source that waits must make Next() return.
  void RequestCancel() noexcept override {}

 private:
  // Hands the requested columns over without a copy.
  Batch Export(const std::vector<Event>& events) const {
    const auto rows = static_cast<int64_t>(events.size());
    auto batch = std::make_unique<EventBatch>(events);
    const auto no_release = [](auto* released) noexcept { released->release = nullptr; };
    std::vector<ArrowSchema> fields;
    for (const auto column : request_.columns) {
      const bool id = column == 0;
      fields.push_back({id ? "l" : "u", id ? "id" : "site", nullptr, 0, 0, nullptr, nullptr, no_release, nullptr});
      batch->columns.push_back({rows, 0, 0, id ? 2 : 3, 0, id ? batch->id_buffers : batch->site_buffers, nullptr, nullptr,
                                no_release, nullptr});
    }
    std::vector<ArrowSchema*> field_pointers;
    for (auto& field : fields) field_pointers.push_back(&field);
    for (auto& column : batch->columns) batch->pointers.push_back(&column);
    const auto width = static_cast<int64_t>(fields.size());
    ArrowSchema schema{"+s", "", nullptr, 0, width, field_pointers.data(), nullptr, no_release, nullptr};
    ArrowArray array{rows, 0, 0, 1, width, &batch->no_nulls, batch->pointers.data(), nullptr,
                     [](ArrowArray* a) noexcept {
                       delete static_cast<EventBatch*>(a->private_data);
                       a->release = nullptr;
                     }, batch.get()};
    batch.release();
    try {
      return ImportArray(&schema, &array);
    } catch (...) {
      // A failed import leaves both structs with the caller.
      if (array.release) array.release(&array);
      if (schema.release) schema.release(&schema);
      throw;
    }
  }

  Schema schema_;
  ScanRequest request_;
  int64_t& sent_;
  int64_t next_ = 0;
};

int main() {
  const Schema events{{{"id", Type::Int64, false, {}}, {"site", Type::Utf8, false, {}}}, {}};
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  int64_t sent = 0;
  session.RegisterQuery("events", session.FromSource(events, [&sent, events](const ScanRequest& request) {
    Schema schema{{}, events.metadata};
    for (const auto column : request.columns) schema.fields.push_back(events.fields[column]);
    return std::make_shared<EventSource>(std::move(schema), request, sent);
  }));

  for (const auto* sql : {"SELECT count(*) AS events FROM events WHERE id >= 95",
                          "SELECT max(id) AS latest FROM events WHERE site = 'rome'"}) {
    sent = 0;
    const auto result = session.Sql(sql).Collect();
    ArrowSchema schema{};
    ArrowArray array{};
    ExportArray(result.batches().front(), &schema, &array);
    std::cout << schema.children[0]->name << '='
              << static_cast<const int64_t*>(array.children[0]->buffers[1])[array.children[0]->offset]
              << ", sent " << sent << '\n';
    array.release(&array);
    schema.release(&schema);
  }
}
