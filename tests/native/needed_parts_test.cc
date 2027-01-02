// SPDX-License-Identifier: MIT
// The step of the planning that leaves out the fields of structs in lists that nobody reads, see needed_parts.h. The answers are in
// tests/sql/lists/fields_of_elements.test and tests/python/test_fields_in_lists_in_parquet.py.
#include "check.h"
#include "needed_parts.h"
#include "parquet_field_ids.h"
#include "quixote/sql.h"
#include "query.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::test;

namespace {
class Posts : public Directory {
 public:
  Posts() {
    EnableParquetSql(session);
    const auto path = (dir / "posts.parquet").generic_string();
    session.Execute("COPY (SELECT i AS id, [{'name': 'a' || i, 'n': i, 'note': 'a long note'}, NULL] AS tags FROM range(3) AS r(i)) TO '" + path + "' (FORMAT parquet)");
    posts = session.Sql("SELECT * FROM '" + path + "'");
  }
  // The plan after the step.
  static JoinChild Planned(const Query& query) {
    const auto& data = QueryAccess::Data(query);
    JoinChild root{data.input, data.Plan()};
    std::vector<SharedProducer> producers;
    ReadNeededParts(root, producers);
    return root;
  }
  // The type of the lists that a part of it reads from the file.
  static std::string TypeOfLists(const JoinChild& part) { return part.input->scan->schema().fields[1].type.ToString(); }

  Session session{MakeTestRuntime({1, 1, 1ULL << 30}), 256ULL << 20};
  std::optional<Query> posts;
};

const Expr kFirst = Col("tags").ListElement(0);

// Many branches can be one part. Each is looked at once, or this would never end.
void SharedBranches() {
  constexpr int kLevels = 60;
  Posts file;
  auto query = *file.posts;
  for (int i = 0; i < kLevels; ++i) query = query.UnionAll(query);
  auto part = Posts::Planned(query.Select({kFirst.StructField("name")}).Limit(1));
  for (int i = 0; i < kLevels; ++i) {
    const auto both = part.input->set_op;
    CHECK(both && both->left.input == both->right.input && both->left.plan == both->right.plan);
    part = both->left;
  }
  CHECK(Posts::TypeOfLists(part) == "list<item: struct<name: utf8>>");
}

// A branch reads a field for its own condition. The others then read it too, because all have the same columns.
void BranchesThatNeedMore() {
  Posts file;
  const auto& posts = *file.posts;
  const auto query = posts.Filter(kFirst.StructField("n").IsNotNull()).UnionAll(posts).UnionAll(posts.Filter(Col("id").IsNotNull()));
  const auto root = Posts::Planned(query.Select({kFirst.StructField("name")}));
  const auto& outer = *root.input->set_op;
  const auto& inner = *outer.left.input->set_op;
  for (const auto* part : {&inner.left, &inner.right, &outer.right}) CHECK(Posts::TypeOfLists(*part) == "list<item: struct<name: utf8, n: int64>>");
  // A table in memory has all fields, so nothing is left out in a branch beside it.
  file.session.Execute("CREATE TABLE more AS SELECT * FROM (VALUES (CAST(9 AS BIGINT), [{'name': 'z', 'n': CAST(1 AS BIGINT), 'note': ''}])) AS v(id, tags)");
  const auto mixed = Posts::Planned(posts.UnionAll(file.session.Sql("SELECT * FROM more")).Select({kFirst.StructField("name")}));
  CHECK(Posts::TypeOfLists(mixed.input->set_op->left) == QueryAccess::Data(posts).input->schema.fields[1].type.ToString());
}
}  // namespace

int main() {
  RUN(SharedBranches());
  RUN(BranchesThatNeedMore());
}
