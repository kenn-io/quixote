// SPDX-License-Identifier: MIT
#include <quixote/aggregate_function.h>
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <iterator>
#include <memory>
#include <memory_resource>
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

// A column of texts or binary values. Row i has the bytes from Begin(i) to End(i).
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

// What the function keeps for one group: a set of users, with one byte for each user, in order and without
// repeats. It stands for a sketch or any other format that SQL cannot merge.
struct Users {
  explicit Users(std::pmr::memory_resource* memory) : set(memory) {}
  void Add(std::string_view more) {
    std::pmr::string merged(set.get_allocator());
    merged.reserve(set.size() + more.size());
    std::set_union(set.begin(), set.end(), more.begin(), more.end(), std::back_inserter(merged),
                   [](unsigned char a, unsigned char b) { return a < b; });
    set.swap(merged);
    any = true;
  }
  std::pmr::string set;  // In memory that counts against the query's limit.
  bool any = false;      // Without a set the answer is null, as for sum().
};

// Row i of the arguments belongs to groups[i].
void AddSets(const Batch& arguments, AggregateStates<Users> groups) {
  const Exported input(arguments);
  const Rows sets(*input.array.children[0]);
  const auto* bytes = static_cast<const char*>(sets.array.buffers[2]);
  for (std::size_t i = 0; i < groups.size(); ++i) {
    if (sets.IsNull(i)) continue;
    groups[i].Add({bytes + sets.Begin(i), static_cast<std::size_t>(sets.End(i) - sets.Begin(i))});
  }
}

// Threads collect the users of a group independently of each other. This puts two of their sets together.
void MergeSets(AggregateStates<Users> from, AggregateStates<Users> into) {
  for (std::size_t i = 0; i < from.size(); ++i)
    if (from[i].any) into[i].Add(from[i].set);
}

Batch Results(AggregateStates<const Users> groups) {
  auto merged = std::make_unique<MergedSets>();
  const auto rows = static_cast<int64_t>(groups.size());
  merged->valid.resize((rows + 7) / 8);
  for (int64_t i = 0; i < rows; ++i) {
    if (groups[i].any) merged->valid[i / 8] |= 1 << (i % 8);
    merged->bytes += groups[i].set;
    // Arrow's offsets have 32 bits here. These small sets cannot reach that, but larger values can.
    if (merged->bytes.size() > INT32_MAX) throw std::length_error("the merged sets exceed 2 GiB");
    merged->ends.push_back(static_cast<int32_t>(merged->bytes.size()));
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

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  session.RegisterAggregate("acme_merge_sets", Aggregate<Users>{
      .arguments = {Type::Binary()},
      .result = Type::Binary(),
      .create = [](const AggregateRequest& request) { return Users(request.memory); },
      .update = AddSets,
      .merge = MergeSets,
      .finish = Results,
  });

  // Two users come back on the second day, so adding up the days would count them twice.
  const auto result = session.Sql(
      "SELECT site, sum(visits) AS visits, acme_merge_sets(users) AS users "
      "FROM (VALUES ('home', 7, x'0a0b0c'), ('home', 5, x'0a0b0d'), ('shop', 2, x'0a')) AS days(site, visits, users) "
      "GROUP BY site ORDER BY site").Collect();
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
