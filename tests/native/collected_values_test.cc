// SPDX-License-Identifier: MIT
// How list() and string_agg() keep the values of a group, see collected.h. All threads of a query count its memory together, so an
// allocation for each value or for each group costs them more than all other work.
#include <algorithm>
#include <memory_resource>
#include <new>
#include <string>
#include <vector>

#include "check.h"
#include "collected.h"
#include "nested.h"
#include "nested_rows.h"
#include "run_test.h"

using namespace nested_rows;

namespace {
class CountedMemory final : public std::pmr::memory_resource {
 public:
  size_t allocations = 0;
  size_t fails_at = SIZE_MAX;

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (++allocations == fails_at) throw std::bad_alloc();
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* at, size_t bytes, size_t alignment) override { std::pmr::new_delete_resource()->deallocate(at, bytes, alignment); }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

const Type kLines = Type::List(Type::Struct({{"item", Type::Utf8}, {"n", Type::Int64}}));
const Type kPair = Type::Struct({{"lines", kLines}, {"note", Type::Utf8}});

// Rows as list(value ORDER BY key) collects them: whether the row counts, the value and the key.
struct Rows {
  Rows(const Type& value, size_t count) : type(Type::Struct({{"counts", Type::Boolean}, {"value", value}, {"key", Type::Int64}})) {
    std::vector<Items> items(3);
    for (size_t i = 0; i < count; ++i) {
      items[0].push_back(Number(1));
      items[1].push_back(Random(maker.random, value, 2));
      items[2].push_back(Number(static_cast<int64_t>(i % 5)));
    }
    for (size_t f = 0; f < 3; ++f) columns.push_back(maker.Make(type.fields()[f].type, items[f]));
    for (size_t f = 0; f < 3; ++f) fields.push_back(ColumnVector(type.fields()[f].type, columns[f]));
    values.packed_fields = fields.data();
  }
  Maker maker{7};
  Type type;
  std::vector<Column> columns;
  std::vector<Vector> fields;
  Vector values{};
};

void AShortValueTakesNoMemoryOfItsOwn() {
  constexpr size_t kRows = 500;
  for (const auto& type : {kPair, kLines, Type::Map(Type::Utf8, Type::Int64), Type(Type::Utf8)}) {
    const Rows rows(type, kRows);
    CountedMemory memory;
    std::pmr::string state(&memory);
    state.reserve(4 << 20);
    size_t shorts = 0;
    for (size_t row = 0; row < kRows; ++row) {
      const auto allocations = memory.allocations, size = state.size();
      CollectValue(rows.type, rows.values, row, state);
      if (state.size() - size > 256) continue;
      CHECK(memory.allocations == allocations && state.size() > size);
      ++shorts;
    }
    CHECK(shorts > kRows / 4 && state.size() < state.capacity());
  }
}

// If the text of the group cannot grow, it has all of the row or none of it.
void ARowIsThereAsAWhole() {
  const Rows rows(kPair, 40);
  size_t failures = 0;
  for (size_t fails_at = 1;; ++fails_at) {
    CountedMemory memory;
    std::pmr::string state(&memory);
    memory.fails_at = fails_at;
    std::string known;
    bool failed = false;
    for (size_t row = 0; row < 40; ++row) {
      try {
        CollectValue(rows.type, rows.values, row, state);
      } catch (const std::bad_alloc&) {
        failed = true;
        ++failures;
        CHECK(std::string_view(state) == known);
        CollectValue(rows.type, rows.values, row, state);  // Now there is memory.
      }
      known = state;
    }
    std::pmr::string whole;
    for (size_t row = 0; row < 40; ++row) CollectValue(rows.type, rows.values, row, whole);
    CHECK(state == whole);
    if (!failed) break;
  }
  CHECK(failures > 5);
}

// The lists of many small groups, each value once. They need room for the results and for one group at a time.
void AGroupTakesNoMemoryOfItsOwn() {
  const Rows rows(Type::Utf8, 8);
  std::pmr::string state;
  for (size_t row = 0; row < 8; ++row) CollectValue(rows.type, rows.values, row, state);
  BoundExpr list{Op::ListAgg, Type::List(Type::Utf8), true};
  list.value = 1;
  for (const auto& type : {Type(Type::Utf8), Type(Type::Int64)}) list.fields.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, type, true}));
  const auto allocations = [&](size_t groups) {
    const std::vector<std::string_view> states(groups, state);
    const Vector collected{.strings = states.data()};
    CountedMemory memory;
    KernelScratch::Slot out(&memory);
    out.validity.assign((groups + 7) / 8, 0);
    std::vector<NestedRow> lists(groups);
    EvaluateCollected(list, collected, groups, {}, out, nullptr, lists);
    for (const auto& one : lists) CHECK(one.encoded == lists.front().encoded && ListSize(one) > 1 && ListSize(one) < 8);
    return memory.allocations;
  };
  const auto few = allocations(10), many = allocations(5000);
  CHECK(many < few + 100);  // The room for the results grows a few times.
}
}  // namespace

int main() {
  RUN(AShortValueTakesNoMemoryOfItsOwn());
  RUN(ARowIsThereAsAWhole());
  RUN(AGroupTakesNoMemoryOfItsOwn());
}
