// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "distinct_group.h"
#include "quixote/query.h"
#include <array>
#include <set>

using namespace quixote;
using namespace quixote::detail;

namespace {
// Force the same hash and lane values for three different groups. A null
// in either key must be distinct from a zero inserted in an earlier batch.
void LateNullKeys() {
  std::pmr::monotonic_buffer_resource resource;
  DistinctTable table(&resource, std::array{Type::Int64, Type::Int64, Type::Int64}, 2);
  const std::array<int64_t, 3> tuple{0, 0, -1};
  const std::array<uint32_t, 1> hash{7};
  const std::array<uint8_t, 3> both{1, 1, 1}, left{1, 0, 1}, right{0, 1, 1};
  for (auto valid : {both, both, right, left, right, both, left})
    table.InsertBatch(tuple, valid, hash);
  CHECK(table.size() == 3);
  CHECK(table.ValidAt(0) && table.ValidAt(1));
  CHECK(!table.ValidAt(3) && table.ValidAt(4));
  CHECK(table.ValidAt(6) && !table.ValidAt(7));
}

// The middle context contributes no values. Fill a frame from the two
// others, then resume partway through the last set. The duplicate across
// contexts must disappear on replay, even across a frame boundary.
void SpillAcrossContexts(const Type& binary, size_t max_rows, size_t max_bytes,
                         const std::vector<size_t>& frame_rows) {
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}}};
  const Schema frames{{{"partial", binary, false}}};
  std::shared_ptr<const BoundPlan> group = std::make_shared<BoundPlan>(
      BindGroupBy(BindInput(schema), {Col("k")}, {Col("v").CountDistinct(), CountRows()}));
  while (group && !DistinctState::HasDistinct(*group)) group = group->upstream;
  CHECK(group);
  const auto storage = DistinctStoragePlan(group);
  const auto operands = DistinctOperands(*group, *storage);
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  BudgetResource resource(budget);
  DistinctState state(&resource, budget, *group, operands, 3);
  KernelScratch scratch(&resource);
  const auto first = FixtureBatch(schema, {{0, 1, 0}, {7, 8, 7}}, 5, true);
  const auto last = FixtureBatch(schema, {{{}, 0, 1}, {7, 7, INT64_MAX}}, 1, true);
  state.IngestBatch(0, scratch, Columns(first), 0, first.num_rows(), {});
  state.IngestBatch(2, scratch, Columns(last), 0, last.num_rows(), {});

  DistinctTable replay(&resource, state.tuple_types(0), 1);
  for (auto rows : frame_rows) {
    auto frame = state.PopSpillKeyFrame(0, frames, max_rows, max_bytes);
    CHECK(frame && frame->num_rows() == rows);
    CHECK(rows == 1 || Columns(*frame)[0].values.size() <= max_bytes);
    replay.MergeKeyFrame(*frame);
  }
  CHECK(!state.PopSpillKeyFrame(0, frames, max_rows, max_bytes));
  std::set<std::pair<Cell, int64_t>> pairs;
  for (size_t i = 0; i < replay.size(); ++i) {
    const auto key = replay.ValidAt(2 * i) ? Cell{replay.KeyAt(2 * i)} : Cell{};
    CHECK(pairs.emplace(key, replay.KeyAt(2 * i + 1)).second);
  }
  CHECK((pairs == decltype(pairs){{0, 7}, {1, 8}, {{}, 7}, {1, INT64_MAX}}));
}
}

int main() {
  LateNullKeys();
  for (auto type : {Type::Binary(), Type::LargeBinary()}) {
    SpillAcrossContexts(type, 3, 1024, {3, 2});
    SpillAcrossContexts(type, 8, 1, {1, 1, 1, 1, 1});
    // A byte remains after the first context. Retry the next key in a fresh frame.
    SpillAcrossContexts(type, 8, 2 * type.offset_width() + 21, {2, 2, 1});
    // Two small integer pairs and one null-key pair fit exactly.
    SpillAcrossContexts(type, 8, 3 * type.offset_width() + 26, {3, 2});
  }
}
