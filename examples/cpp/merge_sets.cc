// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <array>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

using namespace quixote;

// A batch in Arrow's C layout. Its pointers are valid as long as this lives.
struct Exported {
  explicit Exported(const Batch& batch) { ExportArray(batch, &schema, &array); }
  ~Exported() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
  Exported(const Exported&) = delete;
  Exported& operator=(const Exported&) = delete;
  ArrowSchema schema{};
  ArrowArray array{};
};

// A column of texts, binary values or lists. Row i has the bytes, or the items, from Begin(i) to End(i).
struct Rows {
  explicit Rows(const ArrowArray& array) : array(array) {}
  bool IsNull(int64_t i) const {
    const auto* valid = static_cast<const uint8_t*>(array.buffers[0]);
    return valid && !(valid[(array.offset + i) / 8] >> ((array.offset + i) % 8) & 1);
  }
  int32_t Begin(int64_t i) const {
    int32_t begin;  // Arrow does not promise that the buffer is aligned.
    std::memcpy(&begin, static_cast<const char*>(array.buffers[1]) + (array.offset + i) * sizeof(begin), sizeof(begin));
    return begin;
  }
  int32_t End(int64_t i) const { return Begin(i + 1); }
  const ArrowArray& array;
};

// The merged sets in Arrow's C layout. It owns them until Quixote releases it.
struct MergedSets {
  std::vector<uint8_t> valid;
  std::vector<int32_t> ends{0};
  std::string bytes;
  const void* buffers[3];
  const void* no_nulls = nullptr;
  ArrowArray column;
  ArrowArray* columns[1];
};

// Merges sets of users. A set is a binary value with one byte for each user, in order and
// without repeats. It stands for a sketch or any other format that SQL cannot merge.
class MergeSets : public FunctionEvaluator {
 public:
  Batch Evaluate(const Batch& arguments) override {
    auto merged = std::make_unique<MergedSets>();
    int64_t rows = 0;
    {
      const Exported input(arguments);
      const Rows list(*input.array.children[0]), set(*list.array.children[0]);
      const auto* bytes = static_cast<const uint8_t*>(set.array.buffers[2]);
      rows = input.array.length;
      merged->valid.resize((rows + 7) / 8);
      for (int64_t i = 0; i < rows; ++i) {
        std::array<bool, 256> users{};
        bool any = false;  // Without a set the answer is null, as for sum().
        for (auto item = list.IsNull(i) ? list.End(i) : list.Begin(i); item < list.End(i); ++item) {
          if (set.IsNull(item)) continue;
          any = true;
          for (auto at = set.Begin(item); at < set.End(item); ++at) users[bytes[at]] = true;
        }
        if (any) merged->valid[i / 8] |= 1 << (i % 8);
        for (int user = 0; user < 256; ++user)
          if (users[user]) merged->bytes.push_back(static_cast<char>(user));
        // Arrow's offsets have 32 bits here. These small sets cannot reach that, but larger values can.
        if (merged->bytes.size() > INT32_MAX) throw std::length_error("the merged sets of a batch exceed 2 GiB");
        merged->ends.push_back(static_cast<int32_t>(merged->bytes.size()));
      }
    }

    merged->buffers[0] = merged->valid.data();
    merged->buffers[1] = merged->ends.data();
    merged->buffers[2] = merged->bytes.data();
    merged->column = {rows, -1, 0, 3, 0, merged->buffers, nullptr, nullptr,
                      [](ArrowArray* a) noexcept { a->release = nullptr; }, nullptr};
    merged->columns[0] = &merged->column;
    ArrowSchema field{"z", "users", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr,
                      [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr};
    ArrowSchema* fields[] = {&field};
    ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr,
                       [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr};
    ArrowArray array{rows, 0, 0, 1, 1, &merged->no_nulls, merged->columns, nullptr,
                     [](ArrowArray* a) noexcept {
                       delete static_cast<MergedSets*>(a->private_data);
                       a->release = nullptr;
                     }, merged.get()};
    merged.release();
    try {
      return ImportArray(&schema, &array);
    } catch (...) {
      // A failed import leaves both structs with the caller.
      if (array.release) array.release(&array);
      if (schema.release) schema.release(&schema);
      throw;
    }
  }

  // Evaluate() never waits here.
  void RequestCancel() noexcept override {}
};

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  session.RegisterFunction("acme_merge_sets", {
      .arguments = {Type::List(Type::Binary())},
      .result = Type::Binary(),
      .open = [](const CallRequest&) { return std::make_shared<MergeSets>(); }});

  // Two users come back on the second day, so adding up the days would count them twice.
  const auto result = session.Sql(
      "SELECT site, visits, acme_merge_sets(daily) AS users "
      "FROM (SELECT site, sum(visits) AS visits, list(users) AS daily "
      "      FROM (VALUES ('home', 7, x'0a0b0c'), ('home', 5, x'0a0b0d'), ('shop', 2, x'0a')) AS days(site, visits, users) "
      "      GROUP BY site) "
      "ORDER BY site").Collect();
  for (const auto& batch : result.batches()) {
    const Exported rows(batch);
    const Rows site(*rows.array.children[0]), users(*rows.array.children[2]);
    const auto& visits = *rows.array.children[1];
    for (int64_t i = 0; i < rows.array.length; ++i) {
      std::cout << std::string_view(static_cast<const char*>(site.array.buffers[2]) + site.Begin(i), site.End(i) - site.Begin(i))
                << ": visits=" << static_cast<const int64_t*>(visits.buffers[1])[visits.offset + i]
                << ", users=" << users.End(i) - users.Begin(i) << '\n';
    }
  }
}
