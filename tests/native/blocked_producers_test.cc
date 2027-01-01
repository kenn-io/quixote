// SPDX-License-Identifier: MIT
// A context that has a batch for the next stage and finds its channel full goes to sleep with the batch. Whoever makes room has
// to wake it. In a query somebody else often does that a little later, for another reason, so a missing wake stays unseen until it
// is the only one. Here the test is the stage before, and nobody but the stage under test can wake it.
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kLimit = 16 << 20;
const Schema kRows{{{"k", Type::Int64, false, {}}}, {}};

std::shared_ptr<OutputState> Channel() {
  auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  return channel;
}

// Gives `batches` to `channel`, one at a time. This context sleeps while there is no room, and when it has given all.
struct Producer {
  std::shared_ptr<OutputState> channel;
  std::vector<Batch> batches;
  size_t next = 0;

  InvokeResult Step(QueryState& query) {
    {
      std::lock_guard lock(channel->mutex);
      if (channel->finished) return InvokeResult::Finished;
      if (next == batches.size()) channel->finished = true;
      else if (channel->Full()) return channel->BlockProducer();
      else channel->PushBatch(batches[next++]);
      channel->Notify();
    }
    query.Wake();  // For the stage under test. This context comes back by itself.
    return InvokeResult::Ready;
  }
};

// Runs `stage` with one context and the producer with another one, in the order that the seed says. Returns how many rows come out.
uint64_t Run(ChosenOrder& order, Session& session, Invocation stage, const std::shared_ptr<OutputState>& output, Producer producer) {
  uint64_t rows = 0;
  const auto query = RuntimeAccess::Start(session, [&, stage = std::move(stage)](QueryState& state, size_t index) mutable {
    if (index) return producer.Step(state);
    const auto result = stage(state, 0);
    std::lock_guard lock(output->mutex);
    while (const auto batch = output->TakeBatch()) rows += batch->num_rows();
    // It takes what the stage has made, so there is room again at once.
    return result == InvokeResult::OutputBlocked ? InvokeResult::Ready : result;
  }, kLimit, [output] { output->Fail(); }, 2);
  order.RunToEnd(*query);  // Throws if both sleep.
  return rows;
}

std::vector<Batch> Batches(int64_t count, int64_t rows) {
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < count; ++batch) {
    std::vector<Cell> keys;
    for (int64_t row = 0; row < rows; ++row) keys.push_back(batch * rows + row);
    batches.push_back(FixtureBatch(kRows, {std::move(keys)}));
  }
  return batches;
}

// Each side of a join comes in small batches, without a spill directory, with one, and on disk. All of them together are too few for
// a write before the end, which would wake the producer too.
void Joins() {
  struct Directory {
    ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-blocked-producers");
  } const directory;
  enum class Mode { Memory, Directory, Disk };
  for (const auto mode : {Mode::Memory, Mode::Directory, Mode::Disk})
    for (const bool left : {false, true})
      for (uint64_t seed = 0; seed < 5; ++seed) {
        auto [runtime, order] = ChosenOrder::Make({2, 1, 4 * kLimit, mode == Mode::Memory ? std::filesystem::path() : directory.path});
        order->Seed(seed);
        Session session(runtime, kLimit);
        const auto table = session.FromTable(Table::FromBatches(kRows, Batches(1, 1)));
        const auto plan = QueryAccess::Data(table.Join(table, {"k"}, {"k"})).input->join;
        const auto one = Channel(), many = Channel(), output = Channel();
        one->PushBatch(Batches(1, 50).front());
        one->finished = true;
        const JoinsGoToDisk disk(mode == Mode::Disk);
        auto join = MakeJoinPipeline(plan, left ? many : one, left ? one : many, output, std::make_shared<std::atomic<bool>>(false), 1, nullptr);
        const auto what = std::string(left ? "left" : "right") + " side, mode " + std::to_string(int(mode)) + ", seed " + std::to_string(seed);
        try {
          CHECK(Run(*order, session, std::move(join), output, {many, Batches(20, 10)}) == 50);
        } catch (const std::exception& error) {
          throw std::runtime_error(what + ": " + error.what());
        }
        CHECK((runtime->stats().total_spilled_bytes > 0) == (mode == Mode::Disk));
      }
}
}  // namespace

int main() {
  try {
    Joins();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
