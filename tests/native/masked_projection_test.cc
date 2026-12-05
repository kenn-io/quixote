// SPDX-License-Identifier: MIT
#include "masked_projection.h"
#include "array_fixture.h"
#include "runtime_factory.h"
#include "quixote/query.h"
#include <array>
#include <bit>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
class Guarded {
 public:
  explicit Guarded(std::size_t size) : page_(sysconf(_SC_PAGESIZE)) {
    CHECK(size <= page_);
    base_ = mmap(nullptr, page_ * 2, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANON, -1, 0);
    CHECK(base_ != MAP_FAILED);
    CHECK(mprotect(static_cast<std::byte*>(base_) + page_, page_, PROT_NONE) == 0);
    data = static_cast<std::byte*>(base_) + page_ - size;
  }
  ~Guarded() { munmap(base_, page_ * 2); }
  std::byte* data;
 private:
  std::size_t page_;
  void* base_;
};

void RawMasks() {
  CHECK(SelectInt64Masks(nullptr, 0, 0, true, nullptr) == 0);
  AddMaskedInt64(nullptr, nullptr, 0, nullptr, 0, nullptr);
  for (uint64_t rows = 1; rows <= 129; ++rows) {
    Guarded x(rows * 8), y(rows * 8), p(rows * 8), words(((rows + 63) / 64) * 8);
    for (unsigned pattern = 0; pattern < 18; ++pattern) {
      std::vector<uint64_t> wanted, aliased;
      for (uint64_t row = 0; row < rows; ++row) {
        const uint64_t a = row * 2, b = row * 3 + 5;
        const unsigned nibble = pattern < 16 ? pattern :
            pattern == 16 ? (row / 64 == 0 ? 15 : 5) : (row / 64 == 1 ? 15 : 1);
        const int64_t predicate = (nibble & (1U << (row % 4))) ? -1 : 1;
        std::memcpy(x.data + row * 8, &a, 8);
        std::memcpy(y.data + row * 8, &b, 8);
        std::memcpy(p.data + row * 8, &predicate, 8);
        if (predicate < 0) { wanted.push_back(row * 5 + 5); aliased.push_back(row * 4); }
      }
      for (bool less : {false, true}) {
        auto* masks = reinterpret_cast<uint64_t*>(words.data);
        const auto selected = SelectInt64Masks(p.data, rows, less ? 0 : -1, less, masks);
        CHECK(selected == wanted.size());
        for (uint64_t word = 0; word < (rows + 63) / 64; ++word) {
          const auto tail = std::min(uint64_t{64}, rows - word * 64);
          const auto nibble = pattern < 16 ? pattern :
              pattern == 16 ? (word == 0 ? 15 : 5) : (word == 1 ? 15 : 1);
          const uint64_t full = UINT64_C(0x1111111111111111) * nibble;
          CHECK(masks[word] == (full & (tail == 64 ? UINT64_MAX : (uint64_t{1} << tail) - 1)));
        }
        for (bool alias : {false, true}) {
          Guarded output(selected * 8);
          AddMaskedInt64(x.data, alias ? x.data : y.data, rows, masks, selected, output.data);
          const auto& expected = alias ? aliased : wanted;
          if (selected) CHECK(std::memcmp(output.data, expected.data(), selected * 8) == 0);
        }
      }
    }
  }
  std::array<std::byte, 65 * 8 + 1> x{}, y{}, p{}, output{};
  const std::array<int64_t, 4> a{INT64_MAX, INT64_MIN, -1, 42}, b{1, -1, 1, -42};
  const std::array<int64_t, 4> expected{INT64_MIN, INT64_MAX, 0, 0};
  for (unsigned row = 0; row < 65; ++row) {
    std::memcpy(x.data() + row * 8 + 1, &a[row % 4], 8);
    std::memcpy(y.data() + row * 8 + 1, &b[row % 4], 8);
    const int64_t value = -1;
    std::memcpy(p.data() + row * 8 + 1, &value, 8);
  }
  uint64_t masks[2];
  CHECK(SelectInt64Masks(p.data() + 1, 65, 0, true, masks) == 65);
  AddMaskedInt64(x.data() + 1, y.data() + 1, 65, masks, 65, output.data() + 1);
  for (unsigned row = 0; row < 65; ++row)
    CHECK(std::memcmp(output.data() + row * 8 + 1, &expected[row % 4], 8) == 0);
  CHECK(SelectInt64Masks(x.data() + 1, 65, INT64_MIN, true, masks) == 0);
  CHECK(SelectInt64Masks(x.data() + 1, 65, INT64_MAX, false, masks) == 17);
}

void SixteenRowPatterns() {
  Guarded input(16 * 8), word(8);
  auto* mask = reinterpret_cast<uint64_t*>(word.data);
  // Different nibbles expose reordered four-row groups in a wider selector.
  for (uint64_t pattern = 0; pattern < 65536; ++pattern) {
    for (unsigned row = 0; row < 16; ++row) {
      const int64_t value = pattern & (uint64_t{1} << row) ? INT64_MIN : INT64_MAX;
      std::memcpy(input.data + row * 8, &value, 8);
    }
    for (bool less : {false, true}) {
      const auto selected = SelectInt64Masks(input.data, 16, less ? 0 : INT64_MIN, less, mask);
      CHECK(*mask == pattern);
      CHECK(selected == static_cast<uint64_t>(std::popcount(pattern)));
    }
  }
}

void QuarterPatterns() {
  Guarded input(64 * 8), word(8);
  auto* mask = reinterpret_cast<uint64_t*>(word.data);
  for (unsigned offset : {0, 16, 32, 48}) {
    for (unsigned row = 0; row < 64; ++row) {
      const int64_t value = INT64_MAX;
      std::memcpy(input.data + row * 8, &value, 8);
    }
    for (uint64_t pattern = 0; pattern < 65536; ++pattern) {
      for (unsigned row = 0; row < 16; ++row) {
        const int64_t value = pattern & (uint64_t{1} << row) ? INT64_MIN : INT64_MAX;
        std::memcpy(input.data + (offset + row) * 8, &value, 8);
      }
      for (bool less : {false, true}) {
        const auto selected = SelectInt64Masks(input.data, 64, less ? 0 : INT64_MIN, less, mask);
        CHECK(*mask == pattern << offset);
        CHECK(selected == static_cast<uint64_t>(std::popcount(pattern)));
      }
    }
  }
}

void DenseRuns() {
  constexpr uint64_t rows = 509;
  Guarded x(rows * 8), y(rows * 8), p(rows * 8), words(((rows + 63) / 64) * 8);
  for (unsigned pattern = 0; pattern < 4; ++pattern) {
    std::vector<uint64_t> expected;
    for (uint64_t row = 0; row < rows; ++row) {
      const bool keep = pattern == 0 ||
          (pattern == 1 && (row < 256 || (row >= 320 && row < 448) || row % 5 == 0)) ||
          (pattern == 2 && (row / 64) % 2 == 0);
      const uint64_t a = UINT64_MAX - row, b = row * 3 + 1;
      const int64_t predicate = keep ? -1 : 1;
      std::memcpy(x.data + row * 8, &a, 8);
      std::memcpy(y.data + row * 8, &b, 8);
      std::memcpy(p.data + row * 8, &predicate, 8);
      if (keep) expected.push_back(row * 2);
    }
    auto* masks = reinterpret_cast<uint64_t*>(words.data);
    const auto selected = SelectInt64Masks(p.data, rows, 0, true, masks);
    CHECK(selected == expected.size());
    Guarded output(selected * 8);
    AddMaskedInt64(x.data, y.data, rows, masks, selected, output.data);
    if (selected) CHECK(std::memcmp(output.data, expected.data(), selected * 8) == 0);
  }
}

void PublicQueries() {
  const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}},
                        {"p", Type::Int64, false, {}}}, {}};
  std::vector<Cell> x(260), y(260), p(260), expected;
  for (unsigned row = 0; row < 260; ++row) {
    x[row] = row * 2; y[row] = row * 3 + 5;
    p[row] = row < 65 || (row >= 130 && row < 195) ? -1 : 1;
    if (p[row] == Cell(-1)) expected.push_back(row * 5 + 5);
  }
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto query = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {x, y, p}, 3, true)})).Filter(Col("p").Less(Lit(int64_t{0})))
      .Select({Col("x").Add(Col("y"))});
  CHECK(Values(query.Collect({{}, 1})) == expected);
  auto stream = query.Stream({{}, 1});
  std::vector<Batch> held;
  while (auto batch = stream.Next()) held.push_back(std::move(*batch));
  const auto output_schema = stream.schema();
  stream.Close();
  CHECK(Values(Table::FromBatches(output_schema, std::move(held))) == expected);
}

void ComponentBudget() {
  std::vector<Cell> large_x(32768), large_y(32768);
  for (unsigned row = 0; row < 32768; ++row) {
    large_x[row] = row % 1024; large_y[row] = 2 * (row % 1024) + 1;
  }
  const Schema pair{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
  const auto input = FixtureBatch(pair, {large_x, large_y});
  const auto plan = BindSelect(BindFilter(BindInput(pair), Col("x").Less(Lit(int64_t{512}))),
                               {Col("x").Add(Col("y"))});
  CHECK(SupportsMaskedProjection(plan));
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 200 << 10);
  BudgetResource resource(budget);
  std::pmr::vector<uint64_t> masks(&resource);
  auto batch = ProjectMasked(budget, plan, Columns(input), 0, 32768, masks);
  CHECK(batch.has_value());
  auto result = Table::FromBatches(plan.schema, {std::move(*batch)});
  CHECK(result.num_rows() == 16384);
  int64_t sum = 0;
  for (const auto& value : Values(result)) { CHECK(value.has_value()); sum += *value; }
  CHECK(sum == 12574720);
}
}

int main() { RawMasks(); SixteenRowPatterns(); QuarterPatterns(); DenseRuns(); PublicQueries(); ComponentBudget(); }
