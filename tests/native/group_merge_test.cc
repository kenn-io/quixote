// SPDX-License-Identifier: MIT
// How many contexts merge the groups of a stage once its input has ended. One context hands on all of few groups as one batch, and
// each part that several of them have merged is a batch of its own. The order of all steps comes from a seed.
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "quixote/sql.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Merge {
  uint64_t groups, batches;
};

// Groups 131,072 rows, those of one group side by side, so that each group is in one context or in two.
Merge MergeOf(uint64_t groups, size_t contexts, const std::string& keys, uint64_t memory, uint64_t seed) {
  constexpr int64_t kRows = 131'072;
  static const auto table = [] {
    const auto runtime = Runtime::Make({2, 1, 256 << 20});
    Session session(runtime, 128 << 20);
    return session.Sql("SELECT range AS i, 1::BIGINT AS one FROM range(" + std::to_string(kRows) + ")").Collect();
  }();
  auto [runtime, order] = ChosenOrder::Make({contexts, 1, 512 << 20});
  Session session(runtime, memory);
  order->Seed(seed);
  session.RegisterQuery("t", session.FromTable(table));
  // The keys lie far apart, so there is a hash table and no array.
  const auto group = "i // " + std::to_string(kRows / groups);
  auto stream = session.Sql("SELECT " + keys + ", sum(one) AS n FROM (SELECT (" + group + ") * 1000003 AS k, (" + group + ") * 7919 % 100003 * 1009 AS h, 'group ' || (" + group + ")::VARCHAR AS s, one FROM t) AS r GROUP BY " + keys).Stream({.profile = true});
  Merge out{0, 0};
  int64_t rows = 0;
  for (;;) {
    order->RunAll();
    const auto batch = stream.Next();
    if (!batch) break;
    out.groups += batch->num_rows();
    const auto& n = Columns(*batch).back();
    for (uint64_t r = 0; r < batch->num_rows(); ++r) rows += reinterpret_cast<const int64_t*>(n.values.data())[n.offset + r];
  }
  order->RunAll();
  CHECK(rows == kRows);
  const auto profile = *stream.profile();
  const auto grouping = std::ranges::find(profile.operators, "GroupBy", &OperatorProfile::name);
  CHECK(grouping != profile.operators.end());
  out.batches = grouping->batches_out;
  return out;
}

void SeveralContextsMergeSpreadGroups() {
  // In the first two, the keys of each context ascend, and there is a quicker way for these. The third are scattered.
  for (const std::string keys : {"k", "k, s", "h"}) {
    for (uint64_t seed = 0; seed < 5; ++seed) {
      for (const uint64_t groups : {16'384, 32'768}) {
        const auto merge = MergeOf(groups, 8, keys, 384 << 20, seed);
        CHECK(merge.groups == groups && merge.batches > 2);
      }
      // So few are merged before the other contexts are awake.
      CHECK(MergeOf(8'192, 8, keys, 384 << 20, seed).batches == 1);
      // One of two contexts has half of them already, and has to take in only the other half.
      CHECK(MergeOf(32'768, 2, keys, 384 << 20, seed).batches == 1);
      // Waking 64 contexts for a few groups in each takes longer than merging them.
      CHECK(MergeOf(16'384, 64, keys, 384 << 20, seed).batches == 1);
    }
  }
}
// Several contexts need room for all groups a second time. If the groups take much of the memory already, one of them merges.
void LittleMemoryLeavesItToOne() {
  uint64_t least = 0, most = 0;
  for (const uint64_t memory : {6 << 20, 384 << 20}) {
    const auto merge = MergeOf(16'384, 8, "k, s", memory, 1);
    CHECK(merge.groups == 16'384);
    (memory < 64 << 20 ? least : most) = merge.batches;
  }
  CHECK(least == 1 && most > 2);
}
}  // namespace

int main() {
  ReadAheadSettings().step_rows = 1024;  // So there are 128 steps, and every context gets some of them.
  SeveralContextsMergeSpreadGroups();
  LittleMemoryLeavesItToOne();
}
