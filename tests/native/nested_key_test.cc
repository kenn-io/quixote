// SPDX-License-Identifier: MIT
#include <algorithm>
#include <cmath>
#include <cstring>
#include <functional>
#include <iostream>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "check.h"
#include "expression.h"
#include "grouping.h"
#include "kernels.h"
#include "kernels_visit.h"
#include "memory.h"
#include "nested_copy.h"
#include "nested_key.h"
#include "quixote/error.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Random = std::mt19937_64;

struct Fixture {
  std::shared_ptr<MemoryLedger> ledger = std::make_shared<MemoryLedger>();
  std::shared_ptr<QueryBudget> budget = std::make_shared<QueryBudget>(ledger, 64 << 20);
};

template <class T>
Buffer Values(const Fixture& f, const std::vector<T>& values) {
  auto out = MutableBuffer::Allocate(f.budget, values.size() * sizeof(T));
  if (!values.empty()) std::memcpy(out.data(), values.data(), out.size());
  return std::move(out).Freeze();
}

template <class T>
std::vector<T> Pick(Random& random, size_t count, const std::vector<T>& from) {
  std::vector<T> out;
  for (size_t i = 0; i < count; ++i) out.push_back(from[random() % from.size()]);
  return out;
}

// `rows` values after an offset, from few enough that many are equal. No key of a map is null.
Column Make(const Fixture& f, Random& random, const Type& type, uint64_t rows, bool nullable = true) {
  const auto skip = random() % 5;
  const auto count = rows + skip;
  Column out;
  if (nullable && random() % 3) {
    std::vector<uint8_t> valid((count + 7) / 8);
    for (auto& byte : valid) byte = static_cast<uint8_t>(random() | random());
    out.validity = Values(f, valid);
  }
  switch (type.id()) {
    case TypeId::kStruct:
      out.children = NestedColumns::Make(f.budget, type, count, [&](size_t i) { return Make(f, random, type.fields()[i].type, count, type.fields()[i].nullable); });
      break;
    case TypeId::kList: case TypeId::kLargeList: case TypeId::kMap: {
      std::vector<int64_t> ends{static_cast<int64_t>(random() % 2)};
      for (uint64_t i = 0; i < count; ++i) ends.push_back(ends.back() + static_cast<int64_t>(random() % 3));
      out.offset_width = type.offset_width();
      out.offsets = out.offset_width == 8 ? Values(f, ends) : Values(f, std::vector<int32_t>(ends.begin(), ends.end()));
      const auto length = static_cast<uint64_t>(ends.back());
      out.children = NestedColumns::Make(f.budget, type, length, [&](size_t) { 
        return Make(f, random, type.fields().front().type, length, type.fields().front().nullable);
      });
      break;
    }
    case TypeId::Utf8: case TypeId::kLargeBinary: {
      std::string bytes;
      std::vector<int64_t> ends{0};
      for (const auto& text : Pick<std::string>(random, count, {"", "a", "ab", "b", std::string(1, '\0'), std::string("a\0", 2),
                                                               "\1", "a\1", "\xc3\xa9", "\x7f"})) {
        bytes += text;
        ends.push_back(static_cast<int64_t>(bytes.size()));
      }
      out.offset_width = type.offset_width();
      out.offsets = out.offset_width == 8 ? Values(f, ends) : Values(f, std::vector<int32_t>(ends.begin(), ends.end()));
      out.values = Values(f, std::vector<char>(bytes.begin(), bytes.end()));
      break;
    }
    case TypeId::Boolean: out.values = Values(f, Pick<uint8_t>(random, (count + 7) / 8, {0x0f, 0xa5, 0xff, 0})); break;
    case TypeId::Int8: out.values = Values(f, Pick<int8_t>(random, count, {-128, -1, 0, 1, 127})); break;
    case TypeId::UInt16: out.values = Values(f, Pick<uint16_t>(random, count, {0, 1, 255, 256, 65535})); break;
    case TypeId::Int32: out.values = Values(f, Pick<int32_t>(random, count, {INT32_MIN, -256, -1, 0, 1, 256, INT32_MAX})); break;
    case TypeId::Int64: out.values = Values(f, Pick<int64_t>(random, count, {INT64_MIN, -1, 0, 1, INT64_C(1) << 40, INT64_MAX})); break;
    case TypeId::UInt64: out.values = Values(f, Pick<uint64_t>(random, count, {0, 1, UINT64_C(1) << 63, UINT64_MAX})); break;
    case TypeId::Float32: {
      const auto inf = std::numeric_limits<float>::infinity();
      out.values = Values(f, Pick<float>(random, count, {-inf, -1.5f, -0.0f, 0.0f, 1e-40f, 2.0f, inf, NAN, -NAN}));
      break;
    }
    case TypeId::Float64: out.values = Values(f, Pick<double>(random, count, {-HUGE_VAL, -2.0, -1.5, -0.0, 0.0, 1.5, HUGE_VAL, NAN, -NAN})); break;
    case TypeId::Decimal128:
      out.values = Values(f, Pick<Int128>(random, count, {-kInt128Max, Int128{-1} << 64, -1, 0, 1, Int128{1} << 64, kInt128Max}));
      break;
    default: CHECK(!"a type without values");
  }
  out.offset = skip;
  return out;
}

// The order that the keys have to have: a null inside a value goes last.
int Compare(const Type& type, const CellValue& a, const CellValue& b) {
  if (!a.valid || !b.valid) return int(!a.valid) - int(!b.valid);
  if (type.is_nested()) {
    const bool list = type.has_list_offsets();
    const uint64_t left = list ? ListSize(a.nested) : type.fields().size(), right = list ? ListSize(b.nested) : left;
    for (uint64_t i = 0; i < std::min(left, right); ++i)
      if (const auto order = Compare(type.fields()[list ? 0 : i].type, ChildAt(type, a.nested, i), ChildAt(type, b.nested, i)))
        return order;
    return int(left > right) - int(left < right);
  }
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (type.is_floating()) return FloatCompare(FloatValue(a.number, type), FloatValue(b.number, type));
  return int(a.number > b.number) - int(a.number < b.number);
}
int Sign(int value) { return int(value > 0) - int(value < 0); }

void KeysOrderAndDecode() {
  const auto pair = Type::Struct({{"a", Type::Int32}, {"b", Type::Utf8}});
  const std::vector<Type> types{
      Type::List(Type::Int32), Type::LargeList(Type::Int8), Type::List(Type::Utf8), Type::List(Type::LargeBinary()),
      Type::List(Type::Boolean), Type::List(Type::Float32), Type::List(Type::Float64), Type::List(Type::Decimal128(38, 0)),
      Type::List(Type::UInt64), Type::List(Type::List(Type::UInt16)), Type::List(pair), pair, Type::Map(Type::Utf8, Type::Int64),
      Type::Struct({{"l", Type::List(Type::Int64)}, {"s", pair}, {"x", Type::Boolean}, {"d", Type::Float64}})};
  constexpr uint64_t kRows = 60;
  for (uint64_t seed = 0; seed < 8 * types.size(); ++seed) {
    Fixture f;
    Random random(seed);
    const auto& type = types[seed % types.size()];
    const auto column = Make(f, random, type, kRows + 3);
    const auto vector = ColumnVector(type, column, 3);
    const auto same = [](size_t i) { return uint64_t{i}; };
    const auto keys = EncodeKeys(f.budget, type, vector, kRows, same);
    const NestedOrder order(type, column, column, std::pmr::get_default_resource());
    for (uint64_t a = 0; a < kRows; ++a) {
      const auto left = CellAt(type, vector, a);
      CHECK(StringAt(keys, a).has_value() == left.valid);
      for (uint64_t b = 0; left.valid && b < kRows; ++b) {
        const auto right = CellAt(type, vector, b);
        if (right.valid) CHECK(Sign(StringAt(keys, a)->compare(*StringAt(keys, b))) == Sign(Compare(type, left, right)));
        CHECK(Sign(CompareCells(type, left, right)) == (right.valid ? Sign(Compare(type, left, right)) : -1));
        if (right.valid) {
          CHECK(Sign(order.Compare(vector.offset + a, vector.offset + b)) == Sign(Compare(type, left, right)));
          CHECK(order.Equal(vector.offset + a, vector.offset + b) == CellsEqual(type, left, right));
        }
      }
    }
    // The values come back, a NaN or a zero as the one that stands for all.
    const auto back = DecodeKeys(f.budget, type, kRows, [&](size_t i) { return StringAt(keys, i); });
    for (uint64_t i = 0; i < kRows; ++i) CHECK(Compare(type, CellAt(type, back, i), CellAt(type, vector, i)) == 0);

    // Computed values have the same keys, also when only some rows are asked for.
    std::vector<NestedRow> cells(kRows);
    for (uint64_t i = 0; i < kRows; ++i) cells[i] = CellAt(type, vector, i).nested;
    auto computed = vector;
    computed.nested_column = nullptr;
    computed.nested_rows = cells.data();
    computed.offset = 0;
    std::vector<uint8_t> valid((kRows + 7) / 8);
    for (uint64_t i = 0; i < kRows; ++i) bits::SetBitTo(valid.data(), i, CellAt(type, vector, i).valid);
    computed.validity = valid.data();
    const auto some = EncodeKeys(f.budget, type, computed, kRows / 2, [](size_t i) { return uint64_t{kRows - 1 - 2 * i}; });
    for (uint64_t i = 0; i < kRows / 2; ++i) CHECK(StringAt(some, i) == StringAt(keys, kRows - 1 - 2 * i));
  }
}

void DamagedKeys() {
  Fixture f;
  const auto type = Type::List(Type::Int32);
  for (const std::string_view key : {std::string_view("", 0), std::string_view("\1\0\0", 3), std::string_view("\0\0", 2), std::string_view("\2", 1), std::string_view("\3\0\0\0\0\0", 6)}) {
    bool failed = false;
    try {
      DecodeKeys(f.budget, type, 1, [&](size_t) -> StringValue { return key; });
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::Internal;
    }
    CHECK(failed);
  }
}

// Text is written and read in pieces of a megabyte. The bytes that change are everywhere, also next to a cut.
void LongText() {
  Fixture f;
  const auto type = Type::List(Type::Utf8);
  std::string text, key = "\1";
  for (size_t i = 0; i < 2'500'000; ++i) {
    const char c = i % 3 ? 'a' : static_cast<char>(i % 2);
    text += c;
    if (c == 'a') key += c;
    else key += {1, static_cast<char>(c + 1)};
  }
  key += std::string(2, '\0');
  const auto list = DecodeKeys(f.budget, type, 1, [&](size_t) -> StringValue { return key; });
  CHECK(StringAt(list.children->columns[0], 0) == text);
  const auto again = EncodeKeys(f.budget, type, ColumnVector(type, list), 1, [](size_t i) { return uint64_t{i}; });
  CHECK(StringAt(again, 0) == key);
}

void StopWithTheirQuery() {
  Fixture f;
  Random random(1);
  const auto type = Type::List(Type::Int32);
  const auto column = Make(f, random, type, 20);
  const auto vector = ColumnVector(type, column);
  const auto same = [](size_t i) { return uint64_t{i}; };
  const auto keys = EncodeKeys(f.budget, type, vector, 20, same);
  const auto key = [&](size_t i) { return StringAt(keys, i); };
  // One list, longer than its query has memory for, so a cancel must be noticed within the list.
  constexpr size_t kLong = 1'000'000;
  std::vector<Column> elements(1);
  auto numbers = MutableBuffer::Allocate(f.budget, kLong * sizeof(int32_t));
  std::memset(numbers.data(), 0, numbers.size());
  elements[0].values = std::move(numbers).Freeze();
  Column list;
  list.children = NestedColumns::Make(f.budget, type, kLong, [&](size_t) { return elements[0]; });
  const int32_t ends[] = {0, static_cast<int32_t>(kLong)};
  auto offsets = MutableBuffer::Allocate(f.budget, sizeof(ends));
  std::memcpy(offsets.data(), ends, sizeof(ends));
  list.offsets = std::move(offsets).Freeze();
  const auto long_vector = ColumnVector(type, list);
  const auto long_keys = EncodeKeys(f.budget, type, long_vector, 1, same);
  // Two long texts that are equal.
  const auto texts_type = Type::List(Type::Utf8);
  constexpr int32_t kText = 5 << 20;
  std::vector<Column> texts(1);
  const auto bytes_of = [&](const auto& values) {
    auto buffer = MutableBuffer::Allocate(f.budget, std::span(values).size_bytes());
    std::memcpy(buffer.data(), std::data(values), buffer.size());
    return std::move(buffer).Freeze();
  };
  texts[0].values = bytes_of(std::string(2 * kText, 'a'));
  texts[0].offsets = bytes_of(std::array<int32_t, 3>{0, kText, 2 * kText});
  Column text_list;
  text_list.children = NestedColumns::Make(f.budget, texts_type, 2, [&](size_t) { return texts[0]; });
  text_list.offsets = bytes_of(std::array<int32_t, 2>{0, 2});
  const auto text_vector = ColumnVector(texts_type, text_list);
  const auto text_key = "\1" + std::string(6 << 20, 'a') + std::string(2, '\0');
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  for (const bool text : {false, true}) {
    int stopped = 0;
    auto run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
      CHECK(EncodeKeys(query.budget(), type, vector, 20, same, &query).values.size() == keys.values.size());
      // Both have looked for a cancel before there is one. So they can notice it only within the list.
      const NestedOrder order(type, list, list, std::pmr::get_default_resource(), &query);
      StopCheck stop(&query, "comparison cancelled"), text_stop(&query, "comparison cancelled"), equal_stop(&query, "comparison cancelled");
      const auto long_cell = CellAt(type, long_vector, 0);
      const NestedOrder text_order(texts_type, text_list, text_list, std::pmr::get_default_resource(), &query);
      const auto text_cell = CellAt(texts_type, text_vector, 0);
      CHECK(order.Compare(0, 0) == 0 && CompareCells(type, long_cell, long_cell, &stop) == 0);
      CHECK(text_order.Compare(0, 0) == 0 && CompareCells(texts_type, text_cell, text_cell, &text_stop) == 0);
      CHECK(CellsEqual(type, long_cell, long_cell, &equal_stop));
      const std::function<void()> calls[]{
          // The cancel comes when the key is read.
          [&] {
            DecodeKeys(query.budget(), text ? Type::List(Type::Utf8) : type, 1, [&](size_t i) {
              query.Cancel();
              return text ? StringValue(text_key) : StringAt(long_keys, i);
            }, &query);
          },
          [&] { EncodeKeys(query.budget(), type, vector, 20, same, &query); },
          [&] { DecodeKeys(query.budget(), type, 20, key, &query); },
          [&] { EncodeKeys(query.budget(), type, long_vector, 1, same, &query); },
          [&] { order.Compare(0, 0); },
          [&] { CompareCells(type, long_cell, long_cell, &stop); },
          [&] { text_order.Compare(0, 0); },
          [&] { CompareCells(texts_type, text_cell, text_cell, &text_stop); },
          [&] { CellsEqual(type, long_cell, long_cell, &equal_stop); },
      };
      for (const auto& call : calls) {
        try {
          call();
        } catch (const EngineError& error) {
          stopped += error.code() == ErrorCode::Cancelled;
        }
      }
      return InvokeResult::Finished;
    });
    try {
      run->Wait();
    } catch (const EngineError& error) {
      stopped += error.code() == ErrorCode::Cancelled;
    }
    CHECK(stopped == 10);
  }
}

// The greatest list of a table or a group is built from its key at the end. That stops as well.
void ResultsStopWithTheirQuery() {
  Fixture f;
  Random random(1);
  const auto type = Type::List(Type::Int32);
  const auto lists = Make(f, random, type, 20);
  const auto keys = EncodeKeys(f.budget, type, ColumnVector(type, lists), 20, [](size_t i) { return uint64_t{i}; });
  const auto greatest = {Col("l").Max().Alias("m")};
  const auto input = BindInput(Schema{{{"l", type}}});
  const auto one = BindSelect(input, greatest), grouped = BindGroupBy(input, {Lit(true).Alias("k")}, greatest);
  // The projection below the aggregate makes the key.
  const auto columns_of = [&](const BoundPlan& plan) {
    std::vector<Column> columns;
    for (const auto& field : plan.upstream->schema.fields) columns.push_back(field.type == type ? lists : keys);
    return columns;
  };
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  int built = 0, stopped = 0;
  auto run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    BudgetResource resource(query.budget());
    KernelScratch scratch(&resource), group_scratch(&resource);
    std::vector<Accumulator> state(1);
    Accumulate(scratch, one, columns_of(one), 0, 20, {}, state, {});
    GroupState groups(&resource, grouped, &resource);
    AccumulateGroups(group_scratch, grouped, columns_of(grouped), 0, 20, {}, groups);
    const std::function<Batch()> calls[]{
        [&] { return Reduce(query.budget(), one, state, {}, scratch.aggregate_storage, &query); },
        [&] { return ReduceGroups(query.budget(), &resource, grouped, groups, 0, groups.size(), &query); },
    };
    for (const auto& call : calls) built += call().num_rows() == 1;
    query.Cancel();
    for (const auto& call : calls) {
      try {
        call();
      } catch (const EngineError& error) {
        stopped += error.code() == ErrorCode::Cancelled;
      }
    }
    return InvokeResult::Finished;
  });
  try {
    run->Wait();
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Cancelled);
  }
  CHECK(built == 2 && stopped == 2);
}

// A search in lists stops on every way that it can take, also if there is nothing to compare. So does joining them.
void SearchesAndJoinsStopWithTheirQuery() {
  Fixture f;
  Random random(1);
  const auto numbers = Type::List(Type::Int32), texts = Type::List(Type::Utf8);
  const auto input = BindInput(Schema{{{"n", numbers}, {"t", texts}}});
  const std::vector columns{Make(f, random, numbers, 20), Make(f, random, texts, 20)};
  const auto one = Lit(int64_t{1}).Cast(Type::Int32), text = LitUtf8("a"), n = Col("n"), t = Col("t");
  const std::vector<std::pair<Expr, Expr>> pairs{
      {n, one}, {n, LitNull(Type::Int32)}, {t, text}, {t, LitNull(Type::Utf8)}, {n.Slice(Lit(int64_t{1})), one}, {ListPack({LitNull(Type::Int32)}), one}};
  std::vector<Expr> searches;
  for (const auto& [list, value] : pairs) {
    searches.push_back(ExprAccess::ListPosition(list, value).Alias("c" + std::to_string(searches.size())));
    searches.push_back(ExprAccess::ListAny(list, value, ExprAccess::kBefore).Alias("c" + std::to_string(searches.size())));
  }
  const auto nested = ListPack({n, n});
  for (const auto& list : {n, t, n.Slice(Lit(int64_t{1})), ListPack({one}), nested})
    searches.push_back(ExprAccess::ListConcat(list, list, true).Alias("c" + std::to_string(searches.size())));
  const auto plan = BindSelect(input, searches);
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  size_t found = 0, stopped = 0;
  auto run = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    BudgetResource resource(query.budget());
    const auto search = [&](const BoundExpr& expr) {
      KernelScratch scratch(&resource);
      scratch.query = &query;
      return Evaluate(scratch, expr, columns, 0, 20, {}).validity != nullptr;
    };
    for (const auto& expr : plan.values) found += search(*expr);
    query.Cancel();
    for (const auto& expr : plan.values) {
      try {
        search(*expr);
      } catch (const EngineError& error) {
        stopped += error.code() == ErrorCode::Cancelled;
      }
    }
    return InvokeResult::Finished;
  });
  try {
    run->Wait();
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Cancelled);
  }
  CHECK(found == searches.size() && stopped == searches.size());
}
}  // namespace

int main() {
  try {
    KeysOrderAndDecode();
    LongText();
    StopWithTheirQuery();
    ResultsStopWithTheirQuery();
    SearchesAndJoinsStopWithTheirQuery();
    DamagedKeys();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
