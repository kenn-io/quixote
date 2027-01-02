// SPDX-License-Identifier: MIT
// A sort that can write to disk is refused one request for memory after another, and also several in a row. Each time it gives the
// right rows or the memory error, comes to an end, and keeps nothing.
//
//   sort_refusals_test           some of the combinations, and of each some of the requests
//   sort_refusals_test rare      the same for cases that need a certain moment
//   sort_refusals_test all N OF  part N of so many of all combinations, with every request. All together takes 20 minutes.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <memory>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "expression.h"
#include "merge_parts.h"
#include "pipeline.h"
#include "run_test.h"
#include "run_writer.h"
#include "runtime.h"
#include "sort.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-sort-refusals");
};

// The memory of a query that says no to some requests: to `times` of them from number `first` on. Only those of so many bytes have
// a number.
struct Refused {
  size_t first = SIZE_MAX, times = 0;
  uint64_t bytes = 0, most = UINT64_MAX;  // At least, and at most.
  size_t cancel = SIZE_MAX;  // Or the query is cancelled in that step.
  uint64_t large = UINT64_MAX;  // And from the first refusal on, no request for at least so many bytes is granted until the last merge.
  bool plan = false;         // Or a sort cannot plan to merge its runs in parts. It says that it needs a quarter of the limit just then.
};
struct Refusing final : BudgetState {
  using BudgetState::BudgetState;
  std::optional<uint64_t> Reserve(uint64_t bytes, bool optional) override {
    if (refused.plan && will_need.load() == limit / 4) throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    if (counts && asked >= refused.first && bytes >= refused.large && !sorts_on_disk.load()) throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    if (counts && bytes >= refused.bytes && bytes <= refused.most && ++asked >= refused.first && asked - refused.first < refused.times) {
      if (optional) return {};
      throw EngineError(ErrorCode::ResourceLimit, "refused by the test");
    }
    return BudgetState::Reserve(bytes, optional);
  }
  bool counts = true;  // Not while the test makes a batch.
  size_t asked = 0;
  Refused refused;
};

// What the sort makes of the keys: a code for each of a few values, one word, or several words of a text, one after the other.
// It compares rows only if a batch has more than four billion of them.
enum class By { Codes, Numbers, TextKeys };
enum class Texts { Short, Long, OfTheCaller };  // The last ones are long, too, and take no memory until they are copied.
struct Shape {  // The sizes are for codes, which the sort uses from 2,048 rows on. The others have a quarter of the rows.
  const char* name;
  std::vector<int64_t> batches;
  Texts texts = Texts::Short;
  size_t ahead = 1;  // How many of them can wait for the sort at once.
};
const std::vector<Shape> shapes{
    {"full batches", {300, 300, 300, 300, 300, 300, 300, 300}},
    {"empty ones first", {0, 0, 0, 0, 0, 0, 0, 0, 0, 1200, 1200}},
    {"empty ones between", {700, 0, 0, 0, 700, 0, 0, 0, 0, 0, 1000}},
    {"empty ones last", {1200, 1200, 0, 0, 0, 0, 0, 0}},
    {"one batch", {2400}},
    {"one row", {0, 1}},
    {"no rows", {0, 0}},
    {"long texts", {300, 300, 300, 300, 300, 300, 300, 300}, Texts::Long},
    {"long texts of the caller", {300, 300, 300, 300, 300, 300, 300, 300}, Texts::OfTheCaller},
};

struct Sort {
  const Shape& shape;
  By by;
  std::optional<uint64_t> row_limit;
  bool collect;     // into a table, or a stream
  size_t contexts;
  bool ordered;     // Batches in another order say where their rows belong.
  const std::vector<int64_t> expected = Expected();

  struct Outcome {
    bool failed;
    uint64_t written;
    size_t asked, steps = 0;
    bool cancelled = false;
    uint64_t peak = 0;              // The most on disk at once.
    size_t last = 0, finished = 0;  // How many requests there were when the last batches came, and when it was clear that they were.
  };

  int64_t Size(size_t batch) const { return by == By::Codes ? shape.batches[batch] : (shape.batches[batch] + 3) / 4; }
  int64_t RowsBefore(size_t batch) const {
    int64_t rows = 0;
    for (size_t b = 0; b < batch; ++b) rows += Size(b);
    return rows;
  }
  int64_t rows() const { return RowsBefore(shape.batches.size()); }
  int64_t A(int64_t i) const { return i * 7919 % (by == By::Codes ? 5 : 1009); }
  int64_t B(int64_t i) const { return i * 31 % 7; }
  static std::string Text(int64_t a) { return "all keys begin like this " + std::to_string(100'000 + a); }
  std::string V(int64_t i) const { return shape.texts != Texts::Short && i % 170 == 50 && i < 680 ? std::string(20'000, char('a' + i / 170)) : std::to_string(i); }

  std::string Show(uint64_t memory, const Refused& refused = {}) const {
    return std::string(shape.name) + ", by " + (by == By::Codes ? "codes" : by == By::Numbers ? "numbers" : "texts") + ", limit " +
           (row_limit ? std::to_string(*row_limit) : "none") + (collect ? ", table, " : ", stream, ") + std::to_string(contexts) +
           " contexts, " + (ordered ? "ordered" : "unordered") + " input, " + std::to_string(memory) + " bytes, " +
           (refused.times == SIZE_MAX ? "all" : std::to_string(refused.times)) + " requests of at least " + std::to_string(refused.bytes) + " bytes refused from " + std::to_string(refused.first);
  }

  // The numbers of the rows in the right order.
  std::vector<int64_t> Expected() const {
    std::vector<int64_t> order(rows());
    std::iota(order.begin(), order.end(), 0);
    std::ranges::stable_sort(order, {}, [&](int64_t i) { return by == By::Codes ? A(i) * 7 + B(i) : A(i); });
    if (row_limit && *row_limit < order.size()) order.resize(*row_limit);
    return order;
  }

  Batch MakeInput(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, int64_t first, int64_t count) const {
    const auto numbers = [&](uint64_t rows, const auto& number) {
      auto values = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
      for (uint64_t row = 0; row < rows; ++row) reinterpret_cast<int64_t*>(values.data())[row] = number(first + int64_t(row));
      return Column{std::move(values).Freeze(), {}};
    };
    std::vector<Column> columns;
    std::vector<std::string> keys, texts;
    for (int64_t i = first; i < first + count; ++i) keys.push_back(Text(A(i))), texts.push_back(V(i));
    if (by == By::TextKeys) columns.push_back(MakeStrings(budget, count, 4, [&](size_t row) { return StringValue(keys[row]); }));
    else columns.push_back(numbers(count, [this](int64_t i) { return A(i); }));
    columns.push_back(numbers(count, [this](int64_t i) { return B(i); }));
    columns.push_back(numbers(count, [](int64_t i) { return i; }));
    static const auto caller = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 40);
    columns.push_back(MakeStrings(shape.texts == Texts::OfTheCaller ? caller : budget, count, 4, [&](size_t row) { return StringValue(texts[row]); }));
    return MakeSinkBatch(budget, schema, count, columns);
  }

  Outcome Run(uint64_t memory, const std::filesystem::path& disk, const Refused& refused = {}) const {
    const Schema schema{{{"a", by == By::TextKeys ? Type::Utf8 : Type::Int64, false, {}}, {"b", Type::Int64, false, {}}, {"i", Type::Int64, false, {}}, {"v", Type::Utf8, false, {}}}, {}};
    auto bound = BindSort(BindInput(schema), by == By::Codes ? std::vector<SortKey>{{"a"}, {"b"}} : std::vector<SortKey>{{"a"}});
    bound.row_limit = row_limit;
    const auto [runtime, steps] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
    steps->Seed(refused.first);
    std::shared_ptr<Refusing> state;
    bool failed = false, cancelled = false;
    size_t count = 0, last = 0, ended = 0;
    {
      Session session(runtime, memory);
      const auto channel = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
      channel->ordered_output = ordered;
      channel->max_buffered = shape.ahead;
      std::vector<size_t> order(shape.batches.size());
      std::iota(order.begin(), order.end(), size_t{0});
      std::mt19937 random(7);
      if (!ordered) std::ranges::shuffle(order, random);
      auto invoke = MakeSortPipeline(std::make_shared<Input>(schema, channel), std::make_shared<BoundPlan>(std::move(bound)), output, collect, contexts);
      size_t given = 0, got = 0;
      bool finished = false;
      const auto check = [&](const Batch& batch) {
        const auto& columns = Columns(batch);
        const auto number = [&](const Column& column, uint64_t row) { return reinterpret_cast<const int64_t*>(column.values.data())[column.offset + row]; };
        for (uint64_t row = 0; row < batch.num_rows(); ++row, ++got) {
          CHECK(got < expected.size());
          const auto i = number(columns[2], row);
          CHECK(i == expected[got] && number(columns[1], row) == B(i) && *StringAt(columns[3], row) == V(i));
          CHECK(by == By::TextKeys ? *StringAt(columns[0], row) == Text(A(i)) : number(columns[0], row) == A(i));
        }
      };
      const auto query = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
        const auto& budget = query.budget();
        if (!state) {
          state = std::make_shared<Refusing>(budget->state()->ledger, memory, budget->state()->reservation.load());
          state->refused = refused;
          const_cast<std::shared_ptr<BudgetState>&>(budget->state()) = state;
        }
        if (finished) return InvokeResult::Finished;
        CHECK(++count < 200'000);  // It comes to an end.
        if (count == refused.cancel) query.Cancel();
        bool wakes = false;  // The stages before and after the sort do that.
        if (!channel->batch && !channel->finished) {
          wakes = true;
          if (given == order.size()) channel->finished = true, ended = state->asked;
          while (given < order.size() && channel->Count() < shape.ahead) {
            const auto b = order[given++];
            const auto start = RowsBefore(b);
            state->counts = false;
            channel->PushBatch(MakeInput(budget, schema, start, Size(b)), start);
            state->counts = true;
            channel->has_batch = true;
            if (given == order.size()) last = state->asked;
          }
        }
        const auto result = invoke(query, index);
        if (const auto batch = output->TakeBatch()) check(*batch), wakes = true;
        if (output->table) {
          for (const auto& batch : output->table->batches()) check(batch);
          output->table.reset();
          finished = true;
        }
        if (result == InvokeResult::Finished) finished = true;
        if (wakes || finished) query.Wake();
        return finished ? InvokeResult::Finished : result == InvokeResult::Waiting && wakes ? InvokeResult::Ready : result;
      }, {}, {}, contexts);
      try {
        steps->RunToEnd(*query);
        CHECK(got == expected.size());
      } catch (const EngineError& error) {
        cancelled = error.code() == ErrorCode::Cancelled && count >= refused.cancel;
        if (error.code() != ErrorCode::ResourceLimit && !cancelled) throw;
        failed = !cancelled;
      }
      invoke = nullptr;
    }
    const auto stats = runtime->stats();
    CHECK(!stats.working_live_bytes && !stats.active_reserved_bytes && !stats.spilled_bytes && std::filesystem::is_empty(disk));
    CHECK(!state->Used() && !state->in_sorts && !state->will_need && !state->sorts_on_disk);
    return {failed, stats.total_spilled_bytes, state->asked, count, cancelled, stats.peak_spilled_bytes, last, ended};
  }

  // The least memory with which it works, or with which it writes nothing, to about 2 %.
  uint64_t Least(const std::filesystem::path& disk, bool without_disk) const {
    uint64_t less = 8 << 10, enough = 8 << 20;
    CHECK(!Run(enough, disk).failed && !Run(enough, disk).written);
    while (enough - less > enough / 50) {
      const auto memory = less + (enough - less) / 2;
      const auto got = Run(memory, disk);
      (got.failed || (without_disk && got.written) ? less : enough) = memory;
    }
    return enough;
  }
};

struct Tally {
  size_t runs = 0, failed = 0, wrote = 0;  // `wrote` counts the runs that gave all rows and went to disk only because of a refusal.
};

// Refuses one request of the sort after another, or only a sample of about so many, and as many after it.
void RefuseEach(const Sort& sort, uint64_t memory, const std::filesystem::path& disk, size_t sample, Tally& tally, const std::vector<size_t>& in_a_row = {1, 3, 12, SIZE_MAX}) {
  const auto usual = sort.Run(memory, disk);
  const auto step = sample ? 1 + usual.asked / sample : 1;
  size_t start = 1;
  for (const size_t times : in_a_row) {
    for (size_t first = start++;; first += step) try {
      const auto got = sort.Run(memory, disk, {first, times});
      ++tally.runs, tally.failed += got.failed, tally.wrote += !got.failed && got.written && !usual.written;
      if (got.asked < first) break;
    } catch (...) {
      std::cerr << sort.Show(memory, {first, times}) << std::endl;
      throw;
    }
  }
}

// Cancels the query in one step after another, or in a sample of them. Run() looks whether anything is left behind.
void CancelEach(const Sort& sort, uint64_t memory, const std::filesystem::path& disk, bool sample) {
  const auto steps = sort.Run(memory, disk).steps;
  for (size_t step = 1; step <= steps; step += sample ? 1 + steps / 5 : 1) try {
    (void)sort.Run(memory, disk, {.cancel = step});
  } catch (...) {
    std::cerr << sort.Show(memory) << ", cancelled in step " << step << std::endl;
    throw;
  }
}

// With plenty of memory, a sort can do without any single large piece of it. It works in another way then, or goes to disk. If it
// gets the next pieces neither, it goes to disk in parts. The object of the sort itself takes 4 KB, and it cannot do without that.
void RefuseLargePieces(const Sort& sort, const std::filesystem::path& disk, bool sample) {
  constexpr uint64_t memory = 8 << 20, large = 5 << 10;
  for (const size_t times : sample ? std::vector<size_t>{1, 3} : std::vector<size_t>{1, 2, 3, 4}) {
    for (size_t first = 1;; ++first) try {
      const auto got = sort.Run(memory, disk, {first, times, large});
      CHECK(!got.failed || times > 1);
      if (got.asked < first) break;
    } catch (...) {
      std::cerr << sort.Show(memory, {first, times, large}) << std::endl;
      throw;
    }
  }
}
// Which of the cases run, and what came of them.
struct Chosen {
  const bool all;  // Of all combinations and requests, or only of a sample.
  const size_t part, parts;
  size_t number = 0;
  Tally tally;
};
const Shape many{"many batches", std::vector<int64_t>(60, 400)};

// Each shape, and sorts that several contexts do together.
void Sorts(Chosen& chosen, const std::filesystem::path& disk) {
  auto& [all, part, parts, number, tally] = chosen;
  for (const auto& shape : shapes) {
    for (const auto by : {By::Codes, By::Numbers, By::TextKeys}) {
      // With the second limit it looks for a bound, or takes a heap where it would go to disk. The third one leaves out too few rows.
      const uint64_t rows = by == By::Codes ? 2400 : 600;
      for (const auto row_limit : {std::optional<uint64_t>{}, std::optional<uint64_t>{110}, std::optional<uint64_t>{rows * 5 / 8}}) {
        for (unsigned other = 0; other < 8; ++other, ++number) {
          if (all ? number % parts != part : number / 16 * 3 % 8 != other || number / 8 % 2) continue;  // Every second one, each in one way.
          const Sort sort{shape, by, row_limit, (other & 1) != 0, other & 2 ? size_t{3} : size_t{1}, (other & 4) == 0};
          const auto fits = sort.Least(disk, true), works = sort.Least(disk, false);
          const auto before = tally;
          RefuseLargePieces(sort, disk, !all);
          const auto close = fits + fits / 20, on_disk = (fits + works) / 2;
          if (all) RefuseEach(sort, close, disk, 0, tally), RefuseEach(sort, on_disk, disk, 0, tally);
          else RefuseEach(sort, close, disk, 5, tally, {1, 12}), RefuseEach(sort, on_disk, disk, 5, tally, {3, SIZE_MAX});
          CancelEach(sort, close, disk, !all), CancelEach(sort, on_disk, disk, !all);
          if (all) std::cout << sort.Show(fits) << ": " << tally.runs - before.runs << " runs, " << tally.failed - before.failed << " failed, " << tally.wrote - before.wrote << " wrote" << std::endl;
        }
      }
    }
  }
  // Several contexts write the runs, and merge them in many small parts. A context that is refused leaves the run to the others. Of
  // the merge, the first part has to go on where it was, and the others begin again.
  for (const bool ordered : {true, false}) {
    for (const uint64_t memory : {320 << 10, 380 << 10}) {
      if (all ? number++ % parts != part : ordered != (memory < 350 << 10)) continue;
      const Sort sort{many, By::Numbers, {}, false, 4, ordered};
      const auto divided = MergeParts::Divided().load(), shared = RunWriter::Shared().load();
      RefuseEach(sort, memory, disk, all ? 0 : 6, tally), CancelEach(sort, memory, disk, !all);
      CHECK(MergeParts::Divided() - divided > 20 && RunWriter::Shared() - shared > 20);
    }
  }
  // A few rows too many. The sort writes those that come last and keeps the others. If a context gets no memory to divide a batch,
  // all rows go to disk, each once. The codes are few, so the bound lies among equal keys.
  const Shape shorter{"a few rows too many", std::vector<int64_t>(24, 500)}, more{"some rows too many", std::vector<int64_t>(24, 1600)};
  const struct { const Shape& shape; By by; bool collect, ordered; uint64_t kib; } splits[]{
      {shorter, By::Codes, false, true, 760}, {shorter, By::Codes, false, false, 400}, {more, By::Numbers, false, false, 570}, {shorter, By::Codes, true, true, 760}, {more, By::TextKeys, false, true, 860}};
  for (const auto& [shape, by, collect, ordered, kib] : splits) {
    if (all && number++ % parts != part) continue;
    const Sort sort{shape, by, {}, collect, 4, ordered};
    const auto before = SortsSplit().load();
    CHECK(!sort.Run(kib << 10, disk).failed && SortsSplit() == before + 1);
    // One refusal hardly ever ends in the memory error. It did in every second place when the sort left so many runs that only one
    // context could merge them, because that one cannot begin again.
    Tally once;
    RefuseEach(sort, kib << 10, disk, all ? 0 : 8, once, {1}), CancelEach(sort, kib << 10, disk, !all);
    CHECK(once.failed * 4 < once.runs);
    tally.runs += once.runs, tally.failed += once.failed, tally.wrote += once.wrote;
    RefuseEach(sort, kib << 10, disk, all ? 0 : 3, tally, all ? std::vector<size_t>{3, 12, SIZE_MAX} : std::vector<size_t>{12});
  }
}

// What needs a certain moment: batches that are divided together, the last merge, and what several contexts share.
void RareCases(Chosen& chosen, const std::filesystem::path& disk) {
  auto& [all, part, parts, number, tally] = chosen;
  // Of several batches that are divided together, one gets no memory for it. Then none of their rows may stay, and with little memory
  // they end up in different runs. Their many equal rows have to keep the order of the input all the same.
  const struct { int64_t batches, rows; uint64_t kib, large; } ties[]{{196, 60, 860, 7000}, {100, 120, 820, 7700}};
  for (const auto& [batches, rows, kib, large] : ties) {
    if (all && number++ % parts != part) continue;
    const Shape shape{"many short batches", std::vector<int64_t>(batches, rows), Texts::Short, 8};
    const Sort sort{shape, By::Codes, {}, false, 4, true};
    const auto before = SortsSplit().load();
    const auto usual = sort.Run(kib << 10, disk);
    CHECK(!usual.failed && SortsSplit() == before + 1 && usual.finished > usual.last);
    for (auto first = usual.last + 1; first <= usual.finished; first += all ? 1 : 5) try {
      (void)sort.Run(kib << 10, disk, {.first = first, .times = 1, .large = large});
    } catch (...) {
      std::cerr << sort.Show(kib << 10, {first, 1}) << ", and then none for " << large << " bytes" << std::endl;
      throw;
    }
  }
  // One context does the last merge, because there are more runs than several can merge with this memory, or because there is no other.
  // Once rows have gone out it cannot begin again. But it can ask once more, for a batch of rows or for the next block of a run. Only if
  // the memory never comes back, the query ends in the error.
  const Shape short_batches{"short batches", std::vector<int64_t>(200, 60)};
  const struct { By by; size_t contexts; uint64_t kib; bool collect; } merges[]{{By::Codes, 4, 400, false}, {By::Numbers, 1, 200, false}, {By::TextKeys, 1, 300, false}, {By::Numbers, 1, 350, true}};
  for (const auto& [by, contexts, kib, collect] : merges) {
    if (all && number++ % parts != part) continue;
    const Sort sort{short_batches, by, {}, collect, contexts, false};
    const auto divided_before = MergeParts::Divided().load();
    const auto usual = sort.Run(kib << 10, disk);
    CHECK(!usual.failed && usual.written && MergeParts::Divided() == divided_before);
    Tally once;
    RefuseEach(sort, kib << 10, disk, all ? 0 : 20, once, {1}), CancelEach(sort, kib << 10, disk, !all);
    CHECK(once.failed * 5 < once.runs);  // It was more than a third.
    const auto late = usual.asked * 9 / 10;  // While rows go out.
    CHECK(!sort.Run(kib << 10, disk, {late, 3}).failed && sort.Run(kib << 10, disk, {late, SIZE_MAX}).failed);
    // The list of the batches of a table grows while rows go out. These are so few requests that a sample misses them. Something else can ask
    // for as many bytes, but before that. So it is the last request of such a size.
    size_t grown = 0;
    if (collect) for (const size_t places : {15, 31, 63}) {
      Refused list{.bytes = places * sizeof(Batch), .most = places * sizeof(Batch)};
      list.first = sort.Run(kib << 10, disk, list).asked, list.times = 1;
      if (!list.first) continue;
      ++grown;
      CHECK(!sort.Run(kib << 10, disk, list).failed);
    }
    CHECK(!collect || grown);
    tally.runs += once.runs, tally.failed += once.failed, tally.wrote += once.wrote;
  }
  // Batches without rows make no difference, also if the sort takes several at once. It must not note them.
  std::vector<int64_t> with_rows(134, 300), sparse;
  for (const auto rows : with_rows) sparse.insert(sparse.end(), {rows, 0, 0, 0, 0, 0, 0, 0});
  const Shape dense{"batches with rows", with_rows, Texts::Short, 8}, empty{"most batches without rows", sparse, Texts::Short, 8};
  if (!all || number++ % parts == part) {
    const auto splits_before = SortsSplit().load();
    uint64_t with_empty = 0, without = 0;
    for (const bool ordered : {true, false}) {
      for (uint64_t kib = 460; kib <= 740; kib += 40) {
        const auto some = Sort{empty, By::Numbers, {}, false, 4, ordered}.Run(kib << 10, disk), none = Sort{dense, By::Numbers, {}, false, 4, ordered}.Run(kib << 10, disk);
        CHECK(!some.failed && !none.failed);
        with_empty += some.written, without += none.written;
      }
    }
    CHECK(SortsSplit() > splits_before + 10 && with_empty < without + without / 20);
    const Sort refused{empty, By::Numbers, {}, false, 4, false};
    RefuseEach(refused, 600 << 10, disk, all ? 0 : 5, tally, {1}), CancelEach(refused, 600 << 10, disk, !all);
  }
  // Rows with equal keys stay in the order of the input, which comes in another order here, also where a border between two parts
  // lies among them.
  const Shape few{"few keys", std::vector<int64_t>(20, 2000)};
  for (const uint64_t memory : {1000 << 10, 1400 << 10}) {
    const auto divided = MergeParts::Divided().load(), shared = RunWriter::Shared().load();
    const auto got = Sort{few, By::Codes, 16000, false, 4, false}.Run(memory, disk);
    CHECK(!got.failed && MergeParts::Divided() > divided && RunWriter::Shared() > shared);
  }
  // If there is no memory for what several contexts share when they write a run, one of them writes it. What the library adds to
  // the size of a shared object is different on each system.
  size_t written_alone = 0;
  for (uint64_t bytes = sizeof(RunWriter) + 16; bytes <= sizeof(RunWriter) + 64; bytes += 8) {
    const auto shared = RunWriter::Shared().load();
    const auto got = Sort{many, By::Numbers, {}, false, 4, true}.Run(380 << 10, disk, {1, SIZE_MAX, bytes, bytes});
    written_alone += got.asked && !got.failed && got.written && RunWriter::Shared() == shared;
  }
  CHECK(written_alone);
  // The disk gets the space of merged runs back before the next merge, also from those that several contexts have written.
  const Shape longer{"longer batches", std::vector<int64_t>(60, 1600)};
  const auto twice = Sort{longer, By::Numbers, {}, false, 4, true}.Run(260 << 10, disk);
  CHECK(!twice.failed && twice.written > 1500 << 10 && twice.peak < twice.written / 6 * 5);
  // Also if there is no memory to merge them in parts, so that one context merges runs that are merged already with others that are not.
  const Shape most{"most batches", std::vector<int64_t>(180, 4000)};
  const auto divided = MergeParts::Divided().load();
  const auto alone = Sort{most, By::Numbers, {}, false, 4, true}.Run(1700 << 10, disk, {.plan = true});
  CHECK(!alone.failed && MergeParts::Divided() == divided && alone.written > 15'000 << 10 && alone.peak < alone.written / 5 * 4);
}
}  // namespace

int main(int argc, char** argv) {
  const Directory disk;
  sort_step_rows = {.order = 500, .output = 200, .heap = 100, .heaps = 100, .sample = 200, .cut = 4, .free = 1 << 10, .piece = 1 << 10, .divided = 0};
  const bool all = argc > 3, rare = argc == 2;
  CHECK(!rare || argv[1] == std::string("rare"));
  Chosen chosen{all, all ? std::stoul(argv[2]) : 0, all ? std::stoul(argv[3]) : 1};
  if (!rare) Sorts(chosen, disk.path);
  if (all || rare) RareCases(chosen, disk.path);
  const auto& tally = chosen.tally;
  std::cout << MergeParts::Divided() << " merges divided, " << RunWriter::Shared() << " runs written by several contexts" << std::endl;
  std::cout << tally.runs << " runs, " << tally.failed << " with the memory error, " << tally.wrote << " to disk only because of a refusal" << std::endl;
  CHECK(all || (tally.failed && (rare || tally.wrote) && tally.failed + tally.wrote < tally.runs));
}
