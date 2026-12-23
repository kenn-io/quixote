// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

using namespace quixote;

// Row i of an Arrow array has the bytes, or for a list the items, from offsets[i] to offsets[i + 1].
// The array of the items has an offset of its own.
struct Rows {
  explicit Rows(const ArrowArray& array)
      : valid(static_cast<const uint8_t*>(array.buffers[0])),
        ends(static_cast<const int32_t*>(array.buffers[1])), first(array.offset) {}
  bool IsNull(int64_t i) const { return valid && !(valid[(first + i) / 8] >> ((first + i) % 8) & 1); }
  int32_t Begin(int64_t i) const { return ends[first + i]; }
  int32_t End(int64_t i) const { return ends[first + i + 1]; }
  const uint8_t* valid;
  const int32_t* ends;
  int64_t first;
};

// The merged sets in Arrow's C layout. It owns them until Quixote releases it.
struct MergedSets {
  std::vector<int32_t> ends{0};
  std::string bytes;
  const void* buffers[3];
  const void* no_nulls = nullptr;
  ArrowArray column;
  ArrowArray* columns[1];
};

// Merges sets of users. A set is a binary value with one byte for each user, sorted and
// without repeats. It stands for a sketch or any other format that SQL cannot merge.
class MergeSets : public FunctionEvaluator {
 public:
  Batch Evaluate(const Batch& arguments) override {
    ArrowSchema names{};
    ArrowArray input{};
    ExportArray(arguments, &names, &input);
    const auto& lists = *input.children[0];
    const auto& items = *lists.children[0];
    const auto rows = lists.length;
    const Rows list(lists), set(items);
    const auto* bytes = static_cast<const char*>(items.buffers[2]);
    auto merged = std::make_unique<MergedSets>();
    for (int64_t i = 0; i < rows; ++i) {
      std::string users;
      if (!list.IsNull(i)) {
        for (auto item = list.Begin(i); item < list.End(i); ++item)
          if (!set.IsNull(item)) users.append(bytes + set.Begin(item), bytes + set.End(item));
      }
      std::ranges::sort(users);
      const auto repeats = std::ranges::unique(users);
      users.erase(repeats.begin(), repeats.end());
      merged->bytes += users;
      merged->ends.push_back(static_cast<int32_t>(merged->bytes.size()));
    }
    input.release(&input);
    names.release(&names);

    merged->buffers[0] = nullptr;  // no nulls
    merged->buffers[1] = merged->ends.data();
    merged->buffers[2] = merged->bytes.data();
    merged->column = {rows, 0, 0, 3, 0, merged->buffers, nullptr, nullptr,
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
  session.RegisterFunction("acme_merge_sets", {Type::List(Type::Binary())}, Type::Binary(),
                           [] { return std::make_shared<MergeSets>(); });

  // Two users come back on the second day, so adding up the days would count them twice.
  const auto result = session.Sql(
      "SELECT site, visits, acme_merge_sets(daily) AS users "
      "FROM (SELECT site, sum(visits) AS visits, list(users) AS daily "
      "      FROM (VALUES ('home', 7, x'0a0b0c'), ('home', 5, x'0a0b0d'), ('shop', 2, x'0a')) AS days(site, visits, users) "
      "      GROUP BY site) "
      "ORDER BY site").Collect();
  ArrowSchema schema{};
  ArrowArray array{};
  ExportArray(result.batches().front(), &schema, &array);
  const auto& sites = *array.children[0];
  const auto& visits = *array.children[1];
  const auto& users = *array.children[2];
  const Rows site(sites), set(users);
  for (int64_t i = 0; i < array.length; ++i) {
    std::cout << std::string_view(static_cast<const char*>(sites.buffers[2]) + site.Begin(i), site.End(i) - site.Begin(i))
              << ": visits=" << static_cast<const int64_t*>(visits.buffers[1])[visits.offset + i]
              << ", users=" << set.End(i) - set.Begin(i) << '\n';
  }
  array.release(&array);
  schema.release(&schema);
}
