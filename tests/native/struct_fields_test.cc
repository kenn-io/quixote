// SPDX-License-Identifier: MIT
// The step of the planning that takes fields out of structs, see struct_fields.h. The answers are in
// tests/sql/expressions/fields_of_structs.test and tests/python/test_fields_of_structs_in_parquet.py.
#include "check.h"
#include "nested_rows.h"
#include "query.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "struct_fields.h"

using namespace nested_rows;

namespace {
Item Shop(int64_t size) {
  Item shop{false};
  shop.parts = {Number(size), {false, 0, "a long note"}};
  return shop;
}

// Many branches of a query can be one part, as here. A step that looks into each branch would never end.
void SharedBranches(bool structs) {
  constexpr int kLevels = 60;
  const auto shop = Type::Struct({{"size", Type::Int64}, {"note", Type::Utf8}});
  Maker maker(1);
  const auto table = maker.Batches({{{"id", Type::Int64}, {"shop", structs ? shop : Type::Int64}}, {}},
                                   {{Number(1), Number(2)}, {structs ? Shop(5) : Number(5), structs ? Shop(6) : Number(6)}}, {2});
  const Session session(MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20);
  auto query = session.FromTable(table).Select({Col("shop"), Col("id")}).Sort({SortKey{"id"}});
  for (int i = 0; i < kLevels; ++i) query = query.UnionAll(query);
  query = query.Select({structs ? Col("shop").StructField("size") : Col("shop"), Col("id")}).Limit(1);

  const auto& data = QueryAccess::Data(query);
  const JoinChild old{data.input, data.Plan()};
  auto root = old;
  std::vector<SharedProducer> producers;
  ReadFieldsAlone(root, producers);
  CHECK((root.input != old.input) == structs);
  auto part = root;
  for (int i = 0; i < kLevels; ++i) {
    const auto both = part.input->set_op;
    CHECK(both && both->left.input == both->right.input && both->left.plan == both->right.plan);
    part = both->left;
    if (structs) CHECK(part.plan->schema.fields.size() == 3 && part.plan->schema.fields.back().type == Type::Int64);
  }
  CHECK(!part.input->set_op);
}
}  // namespace

int main() {
  RUN(SharedBranches(false));
  RUN(SharedBranches(true));
}
