// SPDX-License-Identifier: MIT
#include <iostream>
#include <memory>
#include <memory_resource>
#include <new>
#include <optional>
#include <vector>

#include "batch.h"
#include "check.h"
#include "failing_new.h"
#include "pipeline.h"
#include "query.h"
#include "runtime_factory.h"
#include "sort.h"

using namespace quixote;
using namespace quixote::detail;

// A shared part copies its small batches into larger ones without holding its lock. If its last reader
// leaves meanwhile, the rows that the copy reads must stay until it ends. No plan is known to do this.
void LastReaderLeavesDuringTheCopy() {
  constexpr size_t kBatches = 2, kRows = 1000;
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto shared = std::make_shared<SharedResult>();
  shared->coalesce = true;
  struct Leaving {
    std::optional<SharedReader> reader;
    // Kept by the rows of the last batch alone. The copy itself holds the first batch.
    std::weak_ptr<std::pmr::memory_resource> rows;
    bool left = false, freed = false;
  } leaving;
  leaving.reader.emplace(shared, nullptr);
  auto running = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    {
      std::vector<Batch> batches;
      for (size_t b = 0; b < kBatches; ++b) {
        auto storage = std::make_shared<std::pmr::monotonic_buffer_resource>();
        leaving.rows = storage;
        auto values = MutableBuffer::Allocate(state.budget(), kRows * sizeof(int64_t), 64, storage);
        auto* data = reinterpret_cast<int64_t*>(values.data());
        for (size_t row = 0; row < kRows; ++row) data[row] = static_cast<int64_t>(b * kRows + row);
        const Column column{std::move(values).Freeze(), {}};
        batches.push_back(MakeBatch(state.budget(), schema, kRows, {&column, 1}));
      }
      shared->output->table = Table::FromBatches(schema, std::move(batches));
    }
    // The first thing the copy allocates is the list of the rows it takes.
    CallBeforeNew(kBatches * kRows * sizeof(SortRow), [](void* argument) {
      auto& at = *static_cast<Leaving*>(argument);
      at.reader->Release();
      at.left = true;
      at.freed = at.rows.expired();
      if (at.freed) throw std::bad_alloc();  // Do not let the copy read them.
    }, &leaving);
    (void)shared->Publish(state, InvokeResult::Finished);
    return InvokeResult::Finished;
  });
  try { running->Wait(); } catch (const std::bad_alloc&) {}
  CHECK(leaving.left);
  CHECK(!leaving.freed);
  // Nobody reads the part any more, so neither its rows nor their copy stay.
  CHECK(shared->output->finished && !shared->output->table);
  CHECK(leaving.rows.expired());
  CHECK(runtime->stats().working_live_bytes == 0);
}

int main() {
  try {
    LastReaderLeavesDuringTheCopy();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
