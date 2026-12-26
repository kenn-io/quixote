// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "list_unnest.h"
#include "query.h"
#include "shared_subplan.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "utf8.h"
#include <atomic>
#include <cstring>
#include <numeric>
#include <string>
#include <utility>

using namespace quixote;
using namespace quixote::detail;

namespace {
const Schema kSchema{{{"id", Type::Int64, false}, {"a", Type::List(Type::Int64)}, {"b", Type::List(Type::Int64)}}};

// The list of row `id`: null, empty, or up to `longest` values that count up from 10 * id, some of them null.
std::optional<std::vector<Cell>> ListOf(int64_t id, int64_t salt, int64_t longest) {
  const auto kind = (id * 7 + salt) % (longest + 2);
  if (kind == longest + 1) return {};
  std::vector<Cell> out;
  for (int64_t i = 0; i < kind; ++i) out.push_back((id + i + salt) % 5 ? Cell{10 * id + i} : Cell{});
  return out;
}

Query Unnest(const Query& query, std::vector<std::string> columns, bool keep_empty = false, std::string position = {}) {
  return QueryAccess::Unnest(query, std::move(columns), keep_empty, std::move(position));
}

Expr ListExpr(int64_t salt, int64_t longest) {
  const auto id = Col("id"), kind = id.Multiply(Lit(int64_t{7})).Add(Lit(salt)).Modulo(Lit(longest + 2));
  const auto type = Type::List(Type::Int64);
  auto out = LitNull(type);
  for (int64_t n = 0; n <= longest; ++n) {
    std::vector<Expr> items;
    for (int64_t i = 0; i < n; ++i)
      items.push_back(IfElse(id.Add(Lit(i + salt)).Modulo(Lit(int64_t{5})).Equal(Lit(int64_t{0})), LitNull(Type::Int64),
                             id.Multiply(Lit(int64_t{10})).Add(Lit(i))));
    out = IfElse(kind.Equal(Lit(n)), ListPack(std::move(items)).Cast(type), out);
  }
  return out;
}

Table Lists(const Session& session, int64_t rows, int64_t batch, int64_t longest = 4) {
  const Schema ids{{{"id", Type::Int64, false}}};
  std::vector<Batch> batches;
  for (int64_t begin = 0; begin < rows; begin += batch) {
    std::vector<Cell> values;
    for (int64_t id = begin; id < std::min(rows, begin + batch); ++id) values.push_back(id);
    batches.push_back(FixtureBatch(ids, {values}, 3, true));
  }
  return session.FromTable(Table::FromBatches(ids, std::move(batches)))
      .Select({Col("id"), ListExpr(0, longest).Alias("a"), ListExpr(3, longest).Alias("b")}).Collect();
}

struct Expected {
  std::vector<Cell> id, a, b, position;
};
Expected Expand(int64_t rows, bool both, bool keep_empty, int64_t longest = 4) {
  Expected out;
  for (int64_t id = 0; id < rows; ++id) {
    const auto a = ListOf(id, 0, longest).value_or(std::vector<Cell>{});
    const auto b = both ? ListOf(id, 3, longest).value_or(std::vector<Cell>{}) : std::vector<Cell>{};
    const auto height = std::max(a.size(), b.size());
    for (size_t i = 0; i < std::max<size_t>(height, keep_empty); ++i) {
      out.id.push_back(id);
      out.a.push_back(i < a.size() ? a[i] : Cell{});
      out.b.push_back(i < b.size() ? b[i] : Cell{});
      out.position.push_back(height ? Cell(i + 1) : Cell{});
    }
  }
  return out;
}

// Batches of output far smaller than a list, a batch of input or both, on one and on many contexts.
void RowsKeepTheirOrder() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const int64_t rows = 300;
  const auto table = Lists(session, rows, 13);
  for (const uint32_t batch_rows : {1U, 3U, 50U, 32768U}) {
    const auto before = std::exchange(detail::unnest_rows, batch_rows);
    for (const size_t contexts : {1, 2, 8}) {
      const auto input = [&] { return session.FromSource(std::make_shared<BatchesSource>(table)); };
      const ExecutionOptions options{.max_contexts = contexts};
      for (const bool keep_empty : {false, true}) {
        const auto one = Unnest(input().Select({Col("id"), Col("a")}), {"a"}, keep_empty, "n").Collect(options);
        const auto expect_one = Expand(rows, false, keep_empty);
        CHECK(Values(one, 0) == expect_one.id && Values(one, 1) == expect_one.a && Values(one, 2) == expect_one.position);
        const auto two = Unnest(input(), {"b", "a"}, keep_empty, "n").Collect(options);
        const auto expect_two = Expand(rows, true, keep_empty);
        CHECK(Values(two, 0) == expect_two.id && Values(two, 1) == expect_two.a);
        CHECK(Values(two, 2) == expect_two.b && Values(two, 3) == expect_two.position);
      }
      // Nobody reads the elements, or the order.
      const auto count = Unnest(input(), {"a", "b"}).Select({CountRows()}).Collect(options);
      CHECK(Values(count) == (std::vector<Cell>{int64_t(Expand(rows, true, false).id.size())}));
      const auto sum = Unnest(input(), {"a"}).Select({Col("a").Sum(), Col("id").Sum()}).Collect(options);
      int64_t a = 0, id = 0;
      const auto expect = Expand(rows, false, false);
      for (const auto& value : expect.a) a += value.value_or(0);
      for (const auto& value : expect.id) id += *value;
      CHECK(Values(sum, 0) == (std::vector<Cell>{a}) && Values(sum, 1) == (std::vector<Cell>{id}));
    }
    detail::unnest_rows = before;
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// Elements of other types, which get to the output in other ways: texts, numbers of each width, and bits.
void ElementsOfAnyType() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto table = Lists(session, 300, 13, 9);
  const auto expect = Expand(300, true, true, 9);
  const auto list_of = [](const Type& type) { return Type::List(type); };
  for (const auto& type : {Type::Utf8, Type::LargeUtf8(), Type::Int32, Type::Int16, Type::Float64, Type::Decimal128(20, 0)}) {
    const auto lists = session.FromTable(table).Select({Col("id"), Col("a").Cast(list_of(type)).Alias("a"), Col("b").Cast(list_of(type)).Alias("b")}).Collect();
    for (const uint32_t batch_rows : {5U, 70U, 32768U}) {
      const auto before = std::exchange(detail::unnest_rows, batch_rows);
      const auto rows = Unnest(session.FromSource(std::make_shared<BatchesSource>(lists)), {"a", "b"}, true)
                            .Select({Col("id"), Col("a").Cast(Type::Int64).Alias("a"), Col("b").Cast(Type::Int64).Alias("b")}).Collect({.max_contexts = 2});
      detail::unnest_rows = before;
      CHECK(Values(rows, 0) == expect.id && Values(rows, 1) == expect.a && Values(rows, 2) == expect.b);
    }
  }
}

// The elements of a series are counted, also from the middle of one on, beside a list and with nulls behind the shorter one.
void ElementsOfASeries() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto table = Lists(session, 90, 13);
  const auto id = Col("id");
  // From id down to -id, or nothing where id is a multiple of 5.
  const auto start = IfElse(id.Modulo(Lit(int64_t{5})).Equal(Lit(int64_t{0})), LitNull(Type::Int64), id);
  const auto series = ExprAccess::Series(start, id.Negate(), Lit(int64_t{-3}), 0, true);
  std::vector<Cell> ids, counted, listed, places;
  for (int64_t i = 0; i < 90; ++i) {
    if (i % 3 != 1) continue;
    const int64_t size = i % 5 ? 2 * i / 3 + 1 : 0;
    const auto list = ListOf(i, 0, 4).value_or(std::vector<Cell>{});
    const auto height = std::max<int64_t>(size, std::ssize(list));
    for (int64_t k = 0; k < std::max<int64_t>(height, 1); ++k) {
      ids.push_back(i);
      counted.push_back(k < size ? Cell{i - 3 * k} : Cell{});
      listed.push_back(k < std::ssize(list) ? list[k] : Cell{});
      places.push_back(height ? Cell{k + 1} : Cell{});
    }
  }
  for (const uint32_t batch_rows : {1U, 7U, 64U, 32768U}) {
    const auto before = std::exchange(detail::unnest_rows, batch_rows);
    const auto lists = session.FromSource(std::make_shared<BatchesSource>(table)).Filter(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1})))
                           .Select({id, series.Alias("s"), Col("a")});
    const auto rows = Unnest(lists, {"s", "a"}, true, "place").Collect({.max_contexts = 2});
    detail::unnest_rows = before;
    CHECK(Values(rows, 0) == ids && Values(rows, 1) == counted && Values(rows, 2) == listed && Values(rows, 3) == places);
  }
  // Nothing is made of a series that is far too long for a list, and a limit ends it.
  const auto up_to = [&](Expr stop) { return ExprAccess::Series(id, std::move(stop), Lit(int64_t{1}), 0, false); };
  for (const size_t contexts : {1, 8}) {
    const ExecutionOptions options{.max_contexts = contexts};
    const auto first = [&](const Query& lists, std::vector<std::string> columns) { return Unnest(lists, std::move(columns)).Limit(3).Collect(options); };
    const auto rows = session.FromTable(table);
    CHECK(Values(first(rows.Select({up_to(id.Add(Lit(int64_t{1} << 40))).Alias("s")}), {"s"}), 0) == (std::vector<Cell>{0, 1, 2}));
    // The lengths of three series together do not fit 64 bits.
    const auto one = rows.Filter(id.Equal(Lit(int64_t{0}))).Select({up_to(Lit(INT64_MAX)).Alias("s"), up_to(Lit(INT64_MAX)).Alias("t"), up_to(Lit(INT64_MAX)).Alias("u")});
    CHECK(Values(first(one, {"s", "t", "u"}), 2) == (std::vector<Cell>{0, 1, 2}));
    bool refused = false;
    try { (void)first(rows.Select({up_to(Lit(INT64_MAX)).Alias("s")}), {"s"}); } catch (const EngineError& e) { refused = e.code() == ErrorCode::Invalid; }
    CHECK(refused);  // The rows of one batch together have more elements than can be counted.
  }
}

// Gives the same batch for ever, or until it is told to stop, and then fails if `error` says so.
class EndlessSource final : public BatchSource {
 public:
  EndlessSource(Batch batch, int fail_after = -1) : batch_(std::move(batch)), fail_after_(fail_after) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    if (cancels) return {};
    if (calls++ == fail_after_) throw EngineError(ErrorCode::IO, "fixture source failure");
    return batch_;
  }
  void RequestCancel() noexcept override { ++cancels; }
  std::atomic<int> calls{0}, cancels{0};

 private:
  Batch batch_;
  const int fail_after_;
};

void ItStopsEarly() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto batch = Lists(session, 100, 100).batches()[0];
  for (const size_t contexts : {1, 8}) {
    const ExecutionOptions options{.max_contexts = contexts};
    // A limit above it.
    auto source = std::make_shared<EndlessSource>(batch);
    const auto limited = Unnest(session.FromSource(source), {"a"}).Limit(5).Collect(options);
    const auto expect = Expand(100, false, false);
    CHECK(Values(limited, 1) == std::vector<Cell>(expect.a.begin(), expect.a.begin() + 5));
    // A stream that its reader closes.
    source = std::make_shared<EndlessSource>(batch);
    {
      auto stream = Unnest(session.FromSource(source), {"a", "b"}).Stream(options);
      CHECK(stream.Next()->num_rows() > 0);
      stream.Close();
    }
    CHECK(source->cancels > 0);
    // A failure below it.
    source = std::make_shared<EndlessSource>(batch, 20);
    std::optional<ErrorCode> error;
    try {
      (void)Unnest(session.FromSource(source), {"a"}).Collect(options);
    } catch (const EngineError& e) {
      error = e.code();
    }
    CHECK(error == ErrorCode::IO);
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void MemoryIsCharged() {
  auto runtime = MakeTestRuntime({2, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto table = Lists(session, 20000, 2000);
  const auto query = [&] { return Unnest(session.FromTable(table), {"a", "b"}).Select({CountRows()}); };
  const std::vector<Cell> count{int64_t(Expand(20000, true, false).id.size())};
  CHECK(Values(query().Collect({.memory_limit = 1 << 20, .max_contexts = 1})) == count);
  // The same sum without the step fits the least limit, and with it does not.
  const auto fits = [&](const Query& rows, uint64_t limit) {
    try {
      (void)rows.Select({Col("id").Sum()}).Collect({.memory_limit = limit, .max_contexts = 1});
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      return false;
    }
    return true;
  };
  uint64_t least = 1 << 10;
  while (!fits(session.FromTable(table), least)) least += 1 << 10;
  const auto expanded = Unnest(session.FromTable(table), {"a"});
  CHECK(!fits(expanded, least + (4 << 10)) && fits(expanded, 1 << 20));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// Wide values end a batch long before its rows do: those of the elements, and those that repeat beside them. One
// that is wider than a batch gets a batch of its own.
void WideValuesEndABatch() {
  constexpr uint64_t kBatch = 64 << 10;  // the least, which a small limit gives
  constexpr int64_t kRows = 120;
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto text = [](int64_t seed, size_t size) {
    auto out = std::to_string(seed) + ":";
    out.resize(std::max(out.size(), size), static_cast<char>('a' + seed % 26));
    return out;
  };
  std::vector<std::string> names, tags;
  std::vector<int32_t> ends{0};
  for (int64_t id = 0; id < kRows; ++id) {
    names.push_back(text(id, id % 50 == 7 ? kBatch + 5000 : 1500));
    for (int64_t i = 0; i < id * 7 % 23; ++i) tags.push_back(text(100 * id + i, id == 40 && i == 2 ? kBatch + 9000 : (id * 31 + i * 517) % 3000));
    ends.push_back(static_cast<int32_t>(tags.size()));
  }
  const auto type = Type::List(Type::Utf8);
  const Schema schema{{{"id", Type::Int64, false}, {"name", Type::Utf8}, {"tags", type}}};
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  std::vector<Batch> batches;
  for (int64_t begin = 0; begin < kRows; begin += 50) {
    const auto rows = std::min<int64_t>(50, kRows - begin);
    std::vector<int64_t> ids(rows);
    std::iota(ids.begin(), ids.end(), begin);
    Column id, list;
    id.values = Buffer::Copy(budget, std::as_bytes(std::span(ids)));
    list.offsets = Buffer::Copy(budget, std::as_bytes(std::span(ends).subspan(begin, rows + 1)));
    list.children = NestedColumns::Make(budget, type, tags.size(), [&](size_t) {
      return MakeStrings(budget, tags.size(), 4, [&](size_t i) -> StringValue { return tags[i]; });
    });
    batches.push_back(MakeBatch(budget, schema, rows, std::vector{id, MakeStrings(budget, rows, 4, [&](size_t i) -> StringValue { return names[begin + i]; }), list}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));

  for (const bool keep_empty : {false, true}) {
    struct Row {
      int64_t id;
      StringValue tag;
    };
    std::vector<Row> expect;
    uint64_t total = 0;
    int64_t too_wide = 0;
    for (int64_t id = 0; id < kRows; ++id) {
      if (keep_empty && ends[id] == ends[id + 1]) expect.push_back({id, {}});
      for (auto i = ends[id]; i < ends[id + 1]; ++i) expect.push_back({id, tags[i]});
    }
    const auto bytes = [&](const Row& row) { return names[row.id].size() + row.tag.value_or("").size(); };
    for (const auto& row : expect) total += bytes(row), too_wide += bytes(row) > kBatch;
    CHECK(too_wide > 20);
    for (const size_t contexts : {1, 2, 8}) {
      const auto limit = contexts * 8 * kBatch;
      auto stream = Unnest(session.FromSource(std::make_shared<BatchesSource>(table)), {"tags"}, keep_empty)
                        .Stream({.memory_limit = limit, .max_contexts = contexts});
      size_t at = 0;
      int64_t made = 0, alone = 0;
      while (const auto batch = stream.Next()) {
        const auto& columns = Columns(*batch);
        CHECK(at + batch->num_rows() <= expect.size());
        uint64_t size = 0;
        for (uint64_t row = 0; row < batch->num_rows(); ++row, ++at) {
          int64_t id;
          std::memcpy(&id, columns[0].values.data() + (columns[0].offset + row) * sizeof(id), sizeof(id));
          CHECK(id == expect[at].id && StringAt(columns[1], row) == StringValue(names[id]) && StringAt(columns[2], row) == expect[at].tag);
          size += bytes(expect[at]);
        }
        CHECK(size <= kBatch || batch->num_rows() == 1);
        alone += size > kBatch;
        ++made;
      }
      CHECK(at == expect.size() && alone == too_wide);
      // The batches are not much smaller than they can be. All of them together do not fit the limit.
      CHECK(made < static_cast<int64_t>(3 * total / kBatch) && (contexts == 8 || total > 4 * limit));
    }
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
  }
}

// One list is far longer than a batch, so its row goes on for many batches of output.
void OneLongList() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const int64_t longest = 40;
  const auto table = Lists(session, 200, 16, longest);
  const auto before = std::exchange(detail::unnest_rows, 7U);
  const auto result = Unnest(session.FromSource(std::make_shared<BatchesSource>(table)), {"a", "b"}).Collect({.max_contexts = 8});
  detail::unnest_rows = before;
  const auto expect = Expand(200, true, false, longest);
  CHECK(Values(result, 0) == expect.id && Values(result, 1) == expect.a && Values(result, 2) == expect.b);
  for (const auto& batch : result.batches()) CHECK(batch.num_rows() <= 7);
}

// The number of threads follows from the rows after the step, not from those before it.
void LongListsAreWorkForManyThreads() {
  auto runtime = MakeTestRuntime({8, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  // Only the offsets of the lists matter here.
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  const auto type = Type::List(Type::Boolean);
  const Schema schema{{{"l", type}}};
  const auto lists = [&](std::vector<int32_t> ends) {
    Column column;
    column.offsets = Buffer::Copy(budget, std::as_bytes(std::span(ends)));
    column.children = NestedColumns::Make(budget, type, ends.back(), [&](size_t) {
      auto bits = MutableBuffer::Allocate(budget, ends.back() / 8 + 1);
      std::memset(bits.data(), 0, bits.size());
      return Column(std::move(bits).Freeze());
    });
    return MakeBatch(budget, schema, ends.size() - 1, std::vector{column});
  };
  const auto table = Table::FromBatches(schema, {lists({10, 20, 100'010}), lists({0, 100'000})});
  const auto query = session.FromTable(table);
  const auto most = [&](const Query& q) { return MostRows(*QueryAccess::Data(q).plan, table); };
  CHECK(most(query) == 3 && most(Unnest(query, {"l"})) == 200'000 && most(Unnest(query, {"l"}, true)) == 200'003);
  CHECK(most(Unnest(query.Select({Col("l").Alias("m")}), {"m"}).Limit(3)) == 200'000);
  CHECK(most(Unnest(query.Limit(1).Select({ListPack({Lit(true), Lit(false)}).Alias("m")}), {"m"})) == 6);
  // Nobody knows how long a computed list is.
  CHECK(!most(Unnest(query.Select({IfElse(Col("l").ListLength().Less(Lit(int64_t{5})), Col("l"), LitNull(type)).Alias("m")}), {"m"})));
  CHECK(Unnest(query, {"l"}).Collect().num_rows() == 200'000);
}

void Refusals() {
  auto runtime = MakeTestRuntime({1, 1, 8ULL << 20});
  Session session(runtime, 4ULL << 20);
  const auto query = session.FromTable(Lists(session, 5, 5));
  const auto code = [&](std::vector<std::string> columns, std::string position = {}) {
    try {
      (void)Unnest(query, std::move(columns), false, std::move(position));
    } catch (const EngineError& error) {
      return std::optional(error.code());
    }
    return std::optional<ErrorCode>{};
  };
  CHECK(!code({"a"}) && !code({"a", "b"}, "n"));
  CHECK(code({}) == ErrorCode::Invalid && code({"x"}) == ErrorCode::Invalid && code({"a", "a"}) == ErrorCode::Invalid);
  CHECK(code({"id"}) == ErrorCode::Type && code({"a"}, "id") == ErrorCode::Invalid);
}
}  // namespace

int main() {
  RowsKeepTheirOrder();
  ElementsOfAnyType();
  ElementsOfASeries();
  ItStopsEarly();
  MemoryIsCharged();
  WideValuesEndABatch();
  OneLongList();
  LongListsAreWorkForManyThreads();
  Refusals();
}
