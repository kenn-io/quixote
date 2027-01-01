// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "list_unnest.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "temporal.h"
#include "utf8.h"
#include <climits>
#include <string>
#include <utility>

using namespace quixote;
using namespace quixote::detail;

namespace {
using V = std::vector<Cell>;
const Schema kSchema{{{"sym", Type::Int64}, {"ts", Type::Int64}, {"close", Type::Int64}, {"volume", Type::Int64}, {"n", Type::Int64, false}}};
constexpr Cell kNull{};

Query Bars(Session& session, const std::vector<V>& columns, int64_t batch, Schema schema = kSchema) {
  std::vector<Batch> batches;
  for (size_t begin = 0; begin < columns[0].size(); begin += batch) {
    std::vector<V> part;
    for (const auto& column : columns) part.emplace_back(column.begin() + begin, column.begin() + std::min<size_t>(column.size(), begin + batch));
    batches.push_back(FixtureBatch(schema, part, 3, true));
  }
  return session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(schema, std::move(batches))));
}

// Sets the most rows of one batch of output.
struct BatchRows {
  explicit BatchRows(uint32_t rows) : before(std::exchange(unnest_rows, rows)) {}
  ~BatchRows() { unnest_rows = before; }
  uint32_t before;
};

void EveryKindOfRow() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  // Series 1 has two rows at 20, series null is one of its own, and one row has no time.
  const std::vector<V> bars{{1, kNull, 1, 1, 1, kNull, 2, 1}, {40, 10, 10, 20, 20, 30, 7, kNull}, {4, 9, 1, 2, kNull, kNull, 8, 6},
                            {40, 90, 10, 20, 21, 91, 80, 60}, {0, 1, 2, 3, 4, 5, 6, 7}};
  for (const uint32_t rows : {1U, 2U, 32768U}) for (const size_t contexts : {1, 8}) for (const int64_t batch : {1, 3, 8}) {
    BatchRows most(rows);
    const auto filled = Bars(session, bars, batch).FillGaps("ts", {"sym"}, 10, {.carry = {"close"}, .zero = {"volume"}})
        .Sort({{"sym"}, {"ts"}}).Collect({.max_contexts = contexts});
    CHECK(filled.schema().fields.size() == 5 && filled.schema().fields[4].name == "n");
    CHECK(Values(filled, 0) == (V{1, 1, 1, 1, 1, 1, 2, kNull, kNull, kNull}));
    CHECK(Values(filled, 1) == (V{10, 20, 20, 30, 40, kNull, 7, 10, 20, 30}));
    // The second row at 20 has no value, and keeps none. The last one that has one goes on.
    CHECK(Values(filled, 2) == (V{1, 2, kNull, 2, 4, 6, 8, 9, 9, kNull}));
    CHECK(Values(filled, 3) == (V{10, 20, 21, 0, 40, 60, 80, 90, 0, 91}));
    CHECK(Values(filled, 4) == (V{2, 3, 4, kNull, 0, 7, 6, 1, kNull, 5}));
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// Without a sort, the rows of one series come in the order of time, though threads share the work.
void SeriesStayInOrder() {
  Session session(MakeTestRuntime({4, 1, 64ULL << 20}), 32ULL << 20);
  std::vector<V> bars(5);
  std::vector<V> want(3);
  for (int64_t sym = 0; sym < 3; ++sym) {
    const int64_t gap = 1 + sym * 40;
    for (int64_t i = 0; i < 20; ++i) {
      const V bar{sym, i * gap, i, 1, i};
      for (size_t c = 0; c < 5; ++c) bars[c].push_back(bar[c]);
      for (int64_t t = 0; t < (i < 19 ? gap : 1); ++t) want[sym].push_back(i * gap + t);
    }
  }
  for (const size_t contexts : {1, 8}) {
    BatchRows most(7);
    const auto filled = Bars(session, bars, 5).FillGaps("ts", {"sym"}, 1, {.carry = {"close"}}).Collect({.max_contexts = contexts});
    std::vector<V> got(3);
    const auto sym = Values(filled, 0), ts = Values(filled, 1), close = Values(filled, 2);
    for (size_t i = 0; i < sym.size(); ++i) {
      got[*sym[i]].push_back(ts[i]);
      CHECK(*close[i] == *ts[i] / (1 + *sym[i] * 40));
    }
    CHECK(got == want);
  }
}

void ValuesAreCarriedOnlySoFar() {
  Session session(MakeTestRuntime({1, 1, 64ULL << 20}), 32ULL << 20);
  // The value at 2 is null, so that of 0 goes on. After 3 from there it is too old.
  const std::vector<V> bars{{1, 1, 1}, {0, 2, 6}, {5, kNull, 7}, {1, 2, 3}, {0, 1, 2}};
  const auto close = [&](FrameBound within, bool nullable) {
    auto schema = kSchema;
    auto rows = bars;
    if (!nullable) {
      schema.fields[2].nullable = false;
      rows[2][1] = 6;
    }
    return Values(Bars(session, rows, 3, schema).FillGaps("ts", {"sym"}, 1, {.carry = {"close"}, .within = std::move(within)}).Collect(), 2);
  };
  CHECK(close({}, true) == (V{5, 5, kNull, 5, 5, 5, 7}) && close({}, false) == (V{5, 5, 6, 6, 6, 6, 7}));
  CHECK(close(3, true) == (V{5, 5, kNull, 5, kNull, kNull, 7}) && close(3, false) == (V{5, 5, 6, 6, 6, 6, 7}));
  CHECK(close(2, false) == (V{5, 5, 6, 6, 6, kNull, 7}) && close(0, true) == (V{5, kNull, kNull, kNull, kNull, kNull, 7}));
}

void EveryTypeOfTime() {
  Session session(MakeTestRuntime({1, 1, 64ULL << 20}), 32ULL << 20);
  const auto times = [&](Type type, V ts, FrameBound every, FrameBound within = {}) {
    auto schema = kSchema;
    schema.fields[1].type = type;
    const auto out = Bars(session, {{1, 1}, std::move(ts), {5, 6}, {1, 1}, {0, 1}}, 2, schema)
        .FillGaps("ts", {}, std::move(every), {.carry = {"close"}, .within = std::move(within)}).Collect();
    CHECK(out.schema().fields[1].type == type);
    return std::pair(Values(out, 1), Values(out, 2));
  };
  for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    const auto minute = 60 * TicksPerSecond(unit);
    for (const auto& type : {Type::Timestamp(unit), Type::Timestamp(unit, "America/New_York")}) {
      // From before 1970, by a minute, carried for 90 seconds.
      const auto [ts, close] = times(type, {-2 * minute, minute}, {1, "minute"}, {90, "second"});
      CHECK(ts == (V{-2 * minute, -minute, 0, minute}) && close == (V{5, 5, kNull, 6}));
    }
  }
  CHECK(times(Type::Date32, {-1, 13}, {1, "week"}).first == (V{-1, 6, 13}));
  CHECK(times(Type::Date32, {0, 3}, {1, "day"}, {1, "day"}).second == (V{5, 5, kNull, 6}));
  CHECK(times(Type::Time(TimeUnit::Second), {0, 7200}, {1, "hour"}, {59, "minute"}) == std::pair(V{0, 3600, 7200}, V{5, kNull, 6}));
  CHECK(times(Type::Int8, {-128, 127}, 85, 100) == std::pair(V{-128, -43, 42, 127}, V{5, 5, kNull, 6}));
  // Farther apart than an Int64 holds.
  const int64_t third = INT64_C(6148914691236517205);
  CHECK(times(Type::Int64, {INT64_MIN, INT64_MAX}, third, INT64_MAX) ==
        std::pair(V{INT64_MIN, INT64_MIN + third, INT64_MIN + third + third, INT64_MAX}, V{5, 5, kNull, 6}));
  CHECK(times(Type::Int64, {INT64_MIN, INT64_MAX}, third, LitUInt64(UINT64_MAX)).second == (V{5, 5, 5, 6}));
  // A million years, which are more microseconds than an Int64 holds.
  CHECK(times(Type::Date32, {-200'000'000, 200'000'000}, {200'000'000, "day"}, {1, "day"}).second == (V{5, kNull, 6}));
  CHECK(times(Type::Date32, {-200'000'000, 200'000'000}, {200'000'000, "day"}, {200'000'000, "day"}).second == (V{5, 5, 6}));
  // From the first time that a column holds to the last one.
  for (const auto& [unit, name] : {std::pair(TimeUnit::Second, "second"), std::pair(TimeUnit::Milli, "millisecond"),
                                   std::pair(TimeUnit::Micro, "microsecond")}) {
    const Type type = Type::Timestamp(unit);
    CHECK(times(type, {INT64_MIN, INT64_MAX}, {third, name}, {1, "minute"}) ==
          std::pair(V{INT64_MIN, INT64_MIN + third, INT64_MIN + third + third, INT64_MAX}, V{5, kNull, kNull, 6}));
    CHECK(times(type, {INT64_MIN, INT64_MAX}, {third, name}, {third, name}).second == (V{5, 5, kNull, 6}));
  }
  // Steps and ages shorter than a microsecond.
  CHECK(times(Type::Timestamp(TimeUnit::Nano), {-300, 700}, {200, "nanosecond"}, {400, "nanosecond"}) ==
        std::pair(V{-300, -100, 100, 300, 500, 700}, V{5, 5, 5, kNull, kNull, 6}));
  CHECK(times(Type::Time(TimeUnit::Nano), {0, 3000}, {1, "microsecond"}, {1000, "nanosecond"}).second == (V{5, 5, kNull, 6}));
  for (const auto& [every, within] : {std::pair(FrameBound{200, "nanosecond"}, FrameBound{1, "microsecond"}), {{1, "microsecond"}, {400, "nanosecond"}}}) {
    std::optional<ErrorCode> code;
    try { (void)times(Type::Time(TimeUnit::Nano), {0, 3000}, every, within); } catch (const EngineError& error) { code = error.code(); }
    CHECK(code == ErrorCode::NotImplemented);
  }
  const int64_t late = INT64_C(9'000'000'000'000'000'000);  // nanoseconds
  CHECK(times(Type::Timestamp(TimeUnit::Nano), {-late, late}, {late / 3 * 2 / 1000, "microsecond"}, {1, "minute"}).second == (V{5, kNull, kNull, 6}));
  CHECK(times(Type::UInt64, {INT64_MAX - 1, INT64_MIN + 1}, 1).first == (V{INT64_MAX - 1, INT64_MAX, INT64_MIN, INT64_MIN + 1}));
}

// Times that cannot be null, and a column that has the name of the one that the step adds for itself.
void TimesWithoutNulls() {
  Session session(MakeTestRuntime({2, 1, 64ULL << 20}), 32ULL << 20);
  const auto query = session.Sql("SELECT i * 3 AS t, 7 + i AS \"next t\", 5 + i AS place, 1 + i AS v FROM range(2) AS r(i)").FillGaps("t", {}, 1, {.carry = {"v"}});
  const auto all = query.Collect();
  CHECK(all.schema().fields.size() == 4 && all.schema().fields[0].name == "t" && all.schema().fields[1].name == "next t");
  CHECK(Values(all, 0) == (V{0, 1, 2, 3}) && Values(all, 1) == (V{7, kNull, kNull, 8}) && Values(all, 2) == (V{5, kNull, kNull, 6}) && Values(all, 3) == (V{1, 1, 1, 2}));
  // Only the columns that somebody reads.
  CHECK(Values(query.Select({Col("place")}).Collect()) == (V{5, kNull, kNull, 6}) && Values(query.Select({CountRows()}).Collect()) == V{4});
  CHECK(Values(query.Filter(Col("t").GreaterEqual(Lit(int64_t{2}))).Select({Col("v")}).Collect()) == (V{1, 2}));
}

// The step before hands on its rows in parts of a batch. The first rows of a part do not stand for those of the batch.
void NullTimesInEveryPart() {
  Session session(MakeTestRuntime({2, 1, 64ULL << 20}), 32ULL << 20);
  // Series with the times 0, 2 and 4, or in every fifth one 0, 2 and NULL.
  const auto gaps = session.Sql("SELECT i // 3 AS k, CASE WHEN i % 15 <> 2 THEN i % 3 * 2 END AS t, i AS v FROM range(15000) AS r(i)").FillGaps("t", {"k"}, 1, {});
  const auto sums = session.Sql("SELECT count(*), count(t), sum(t)::BIGINT, count(v), sum(v)::BIGINT FROM g", {{"g", gaps}}).Collect();
  const V want{4000 * 5 + 1000 * 4, 4000 * 5 + 1000 * 3, 4000 * 10 + 1000 * 3, 15000, 112'492'500};
  for (size_t c = 0; c < want.size(); ++c) CHECK(Values(sums, c) == V{want[c]});
}

// A limit above needs only a few of the rows that a long gap has.
void LongGapsStopEarly() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const std::vector<V> bars{{1, 1, 2, 2}, {0, INT64_C(1) << 31, 5, 6}, {1, 2, 3, 4}, {1, 2, 3, 4}, {0, 1, 2, 3}};
  for (const size_t contexts : {1, 8}) {
    CHECK(Values(Bars(session, bars, 2).FillGaps("ts", {"sym"}, 1).Limit(3).Collect({.max_contexts = contexts})).size() == 3);
    auto stream = Bars(session, bars, 2).FillGaps("ts", {"sym"}, 1).Stream({.max_contexts = contexts});
    for (int i = 0; i < 3; ++i) CHECK(stream.Next()->num_rows() > 0);
    stream.Close();
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// The names of all rows together are far larger than the limit, so the batches have to be small.
void LongNamesEndABatch() {
  auto runtime = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(runtime, 32ULL << 20);
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 32 << 20);
  const Schema schema{{{"name", Type::Utf8}, {"ts", Type::Int64}}};
  const std::string name(30'000, 'x');
  const auto times = FixtureBatch({{schema.fields[1]}, {}}, {{0, 400, 800}});
  const auto table = Table::FromBatches(schema, {MakeBatch(budget, schema, 3, std::vector{
      MakeStrings(budget, 3, 4, [&](size_t) -> StringValue { return name; }), Columns(times)[0]})});
  for (const size_t contexts : {1, 4}) {
    uint64_t rows = 0;
    auto stream = session.FromTable(table).FillGaps("ts", {"name"}, 1).Stream({.memory_limit = 4 << 20, .max_contexts = contexts});
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 801);
  }
}

void Refusals() {
  Session session(MakeTestRuntime({1, 1, 64ULL << 20}), 32ULL << 20);
  auto schema = kSchema;
  schema.fields[1].type = Type::Timestamp(TimeUnit::Second);
  schema.fields.push_back({"text", Type::Utf8});
  schema.fields.push_back({"real", Type::Float64});
  const auto error = [&](const V& ts, std::vector<std::string> series, FrameBound every, GapOptions options = {}, std::string time = "ts") {
    try {
      const auto rows = Bars(session, {{7, 7}, ts, {1, 1}, {1, 1}, {0, 1}}, 2, {{schema.fields.begin(), schema.fields.begin() + 5}, {}})
          .Select({Col("sym"), Col("ts"), Col("close"), Col("volume"), Col("n"), LitUtf8("a").Alias("text"), Lit(1.).Alias("real")});
      (void)rows.FillGaps(std::move(time), std::move(series), std::move(every), std::move(options)).Collect();
    } catch (const EngineError& e) {
      return std::string(e.what());
    }
    return std::string();
  };
  const auto has = [](const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; };
  const FrameBound minute{1, "minute"};
  CHECK(error({0, 120}, {"sym"}, minute).empty() && error({0, 120}, {"sym", "text"}, minute, {{"close"}, {"real"}}).empty());
  const auto off = error({0, 90}, {"sym", "text"}, minute);
  CHECK(has(off, "from 1970-01-01 00:00:00 to 1970-01-01 00:01:30 of sym = 7, text = a is not a whole number of steps"));
  CHECK(has(error({0, INT64_C(1) << 40}, {}, {1, "second"}), "are 1099511627776 steps"));
  CHECK(has(error({0, 1}, {}, {}), "needs the time between two rows") && has(error({0, 1}, {}, {1, "month"}), "fixed length"));
  CHECK(has(error({0, 1}, {}, {0, "second"}), "positive") && has(error({0, 1}, {}, {-1, "second"}), "positive"));
  CHECK(has(error({0, 1}, {}, {1500, "millisecond"}), "whole number of units"));
  CHECK(has(error({0, 1}, {}, {INT64_MAX, "week"}), "longer than any distance"));
  CHECK(has(error({0, 1}, {}, minute, {{"close"}, {}, {-1, "second"}}), "cannot be negative"));
  CHECK(has(error({0, 1}, {}, minute, {{"close"}, {}, {1, "month"}}), "fixed length"));
  CHECK(has(error({0, 1}, {"none"}, minute), "unknown column: none") && has(error({0, 1}, {}, minute, {}, "none"), "unknown column: none"));
  CHECK(has(error({0, 1}, {"ts"}, minute), "'ts' twice") && has(error({0, 1}, {}, minute, {{"close"}, {"close"}}), "'close' twice"));
  CHECK(has(error({0, 1}, {}, minute, {{}, {"text"}}), "only numbers") && has(error({0, 1}, {}, 1, {}, "real"), "the time of a series must be"));
}
}  // namespace

int main() {
  EveryKindOfRow();
  SeriesStayInOrder();
  ValuesAreCarriedOnlySoFar();
  EveryTypeOfTime();
  TimesWithoutNulls();
  NullTimesInEveryPart();
  LongGapsStopEarly();
  LongNamesEndABatch();
  Refusals();
}
