// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include "check.h"
#include "runtime_factory.h"
#include <cstring>

void DateQuery() {
  using namespace quixote;
  using namespace std::chrono;
  int32_t days[]{-1, 8766, 9131};
  const void* buffers[]{nullptr, days};
  ArrowSchema schema{"tdD", "day", nullptr, 0, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray array{3, 0, 0, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  ArrowSchema out_schema{}; ArrowArray out{};
  {
    auto input = ImportArray(&schema, &array);
    auto runtime = MakeConsumerRuntime({1, 1, 65536});
    Session session(runtime, 32768);
    auto result = session.FromTable(Table::FromBatches(input.schema(), {input}))
        .Filter(Lit(sys_days{year{1994}/1/1}).LessEqual(Col("day")))
        .Filter(Col("day").Less(Lit(sys_days{year{1995}/1/1})))
        .Select({Col("day"), Col("day").DateAddDays(Lit(int64_t{31})).Month()}).Collect(ExecutionOptions{.profile = true});
    auto profile = result.profile();
    CHECK(profile && !profile->Summary().empty() && !profile->ToOtelJson().empty() && !profile->ToChromeTraceJson().empty());
    CHECK(result.num_rows() == 1);
    ExportArray(result.batches()[0], &out_schema, &out);
    session.Close(); runtime->Close();
  }
  CHECK(std::strcmp(out_schema.children[0]->format, "tdD") == 0);
  int32_t day;
  std::memcpy(&day, static_cast<const char*>(out.children[0]->buffers[1]) + out.children[0]->offset * 4, 4);
  CHECK(day == 8766);
  CHECK(std::strcmp(out_schema.children[1]->format, "l") == 0);
  int64_t month;
  std::memcpy(&month, static_cast<const char*>(out.children[1]->buffers[1]) + out.children[1]->offset * 8, 8);
  CHECK(month == 2);
  out.release(&out); out_schema.release(&out_schema);
}

void AggregateStages() {
  using namespace quixote;
  int64_t values[]{1, 2, 3};
  const void* buffers[]{nullptr, values};
  ArrowSchema schema{"l", "x", nullptr, 0, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray array{3, 0, 0, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  ArrowSchema output_schema{}; ArrowArray output{};
  {
    auto input = ImportArray(&schema, &array);
    auto runtime = MakeConsumerRuntime({1, 1, 512 << 10});
    Session session(runtime, 128 << 10);
    auto rows = session.FromTable(Table::FromBatches(input.schema(), {input}));
    auto page = rows.Limit(1, 1).Select({
        Coalesce({Col("x").Negate().Abs(), Lit(int64_t{0})}).Alias("magnitude"),
        LitDecimal("-12.51").Round(1).Floor().Ceil().Cast(Type::Int64).Alias("rounded"),
        LitTimestamp({-1, true}).DateTrunc("minute").Cast(Type::Int64).Alias("minute")}).Collect();
    CHECK(page.num_rows() == 1);
    ArrowSchema page_schema{}; ArrowArray page_array{};
    ExportArray(page.batches()[0], &page_schema, &page_array);
    int64_t expected[]{2, -13, -60000000};
    for (size_t i = 0; i < 3; ++i) {
      auto* column = page_array.children[i];
      int64_t value;
      std::memcpy(&value, static_cast<const char*>(column->buffers[1]) + 8 * column->offset, 8);
      CHECK(value == expected[i]);
    }
    page_array.release(&page_array); page_schema.release(&page_schema);
    auto floats = rows.Select({Col("x").Cast(Type::Float32).Add(LitFloat32(0.5f))}).Collect();
    CHECK(floats.schema().fields[0].type == Type::Float32);
    ArrowSchema float_schema{}; ArrowArray float_array{};
    ExportArray(floats.batches()[0], &float_schema, &float_array);
    CHECK(std::strcmp(float_schema.children[0]->format, "f") == 0);
    CHECK(static_cast<const float*>(float_array.children[0]->buffers[1])[1] == 2.5f);
    float_array.release(&float_array); float_schema.release(&float_schema);
    auto ints = rows.Select({Col("x").Cast(Type::UInt16), LitUInt64(UINT64_MAX)}).Collect();
    ArrowSchema int_schema{}; ArrowArray int_array{};
    ExportArray(ints.batches()[0], &int_schema, &int_array);
    CHECK(std::strcmp(int_schema.children[0]->format, "S") == 0);
    CHECK(std::strcmp(int_schema.children[1]->format, "L") == 0);
    CHECK(static_cast<const uint16_t*>(int_array.children[0]->buffers[1])[1] == 2);
    CHECK(static_cast<const uint64_t*>(int_array.children[1]->buffers[1])[1] == UINT64_MAX);
    int_array.release(&int_array); int_schema.release(&int_schema);
    auto value = NullIf(Col("x").Modulo(Lit(int64_t{2})), Lit(int64_t{0}));
    auto word = LitUtf8("a/b").Replace("/", "::").SplitPart("::", -1);
    auto digit = Col("x").Cast(Type::Utf8).RegexpExtract("([0-9])", 1);
    auto label = digit.RegexpReplace("([0-9])", R"(item-\1)");
    CHECK(rows.Filter(label.RegexpLike("^item-2$")).Collect().num_rows() == 1);
    auto summary = rows.Filter(word.Equal(LitUtf8("b"))).Select({
        Col("x").StddevSamp(), value.AnyValue(), Col("x").Multiply(Col("x")).BitOr().Alias("or"),
        Col("x").Add(Lit(int64_t{4})).BitAnd().Alias("and"), Col("x").Multiply(Col("x")).BitXor().Alias("xor")}).Collect();
    ArrowSchema summary_schema{}; ArrowArray summary_array{};
    ExportArray(summary.batches()[0], &summary_schema, &summary_array);
    CHECK(summary_array.length == 1);
    for (int i = 0; i < 5; ++i) {
      const auto* child = summary_array.children[i];
      const auto* valid = static_cast<const uint8_t*>(child->buffers[0]);
      CHECK(!valid || (valid[child->offset / 8] & (1U << (child->offset % 8))));
    }
    CHECK(*static_cast<const double*>(summary_array.children[0]->buffers[1]) == 1.);
    CHECK(*static_cast<const int64_t*>(summary_array.children[1]->buffers[1]) == 1);
    // Of 1, 4 and 9, then 5, 6 and 7.
    CHECK(*static_cast<const int64_t*>(summary_array.children[2]->buffers[1]) == 13);
    CHECK(*static_cast<const int64_t*>(summary_array.children[3]->buffers[1]) == 4);
    CHECK(*static_cast<const int64_t*>(summary_array.children[4]->buffers[1]) == 12);
    summary_array.release(&summary_array); summary_schema.release(&summary_schema);
    auto twice = rows.UnionAll(rows);
    CHECK(twice.Intersect(twice).Collect().num_rows() == 3);
    CHECK(twice.Intersect(twice, true).Collect().num_rows() == 6);
    CHECK(twice.Except(rows.Limit(1)).Collect().num_rows() == 2);
    CHECK(twice.Except(rows.Limit(1), true).Collect().num_rows() == 5);
    auto unique = twice.Distinct();
    CHECK(unique.Collect().num_rows() == 3);
    auto counts = unique.GroupBy({}, {Col("x").CountDistinct()}).Collect();
    ArrowSchema count_schema{}; ArrowArray count_array{};
    ExportArray(counts.batches()[0], &count_schema, &count_array);
    CHECK(*static_cast<const int64_t*>(count_array.children[0]->buffers[1]) == 3);
    count_array.release(&count_array); count_schema.release(&count_schema);
    auto doubled = rows.UnionAll(rows).Select({Col("x").Sum()}).Collect();
    ArrowSchema sum_schema{}; ArrowArray sum_array{};
    ExportArray(doubled.batches()[0], &sum_schema, &sum_array);
    CHECK(*static_cast<const int64_t*>(sum_array.children[0]->buffers[1]) == 12);
    sum_array.release(&sum_array); sum_schema.release(&sum_schema);
    auto ranked = session.FromTable(Table::FromBatches(input.schema(), {input}))
        .Window({}, {{"x", true}}, {RowNumber().Alias("position")})
        .Filter(Col("position").Equal(Lit(int64_t{1}))).Collect();
    CHECK(ranked.num_rows() == 1);
    ArrowSchema ranked_schema{}; ArrowArray ranked_array{};
    ExportArray(ranked.batches()[0], &ranked_schema, &ranked_array);
    int64_t highest;
    const auto* x = ranked_array.children[0];
    std::memcpy(&highest, static_cast<const int64_t*>(x->buffers[1]) + x->offset, sizeof(highest));
    CHECK(highest == 3);
    ranked_array.release(&ranked_array); ranked_schema.release(&ranked_schema);
    auto limited = session.FromTable(Table::FromBatches(input.schema(), {input}))
        .Sort({{"x", true}}).Limit(2).Select({Col("x").Sum().Alias("count")}).Collect();
    CHECK(limited.num_rows() == 1);
    ArrowSchema limited_schema{}; ArrowArray limited_array{};
    ExportArray(limited.batches()[0], &limited_schema, &limited_array);
    int64_t count;
    std::memcpy(&count, limited_array.children[0]->buffers[1], sizeof(count));
    CHECK(count == 5);
    limited_array.release(&limited_array); limited_schema.release(&limited_schema);
    auto query = session.FromTable(Table::FromBatches(input.schema(), {input}))
        .GroupBy({Col("x").Less(Lit(int64_t{3})).Alias("small")},
                 {Col("x").Sum().Alias("total")})
        .Filter(Col("small"))
        .Select({Col("total").Add(Lit(int64_t{4})).Alias("answer")});
    CHECK(query.schema().fields.size() == 1);
    CHECK(query.schema().fields[0].name == "answer");
    auto result = query.Collect();
    CHECK(result.num_rows() == 1);
    auto stream = query.Select({Col("answer").Sum().Alias("sum")}).Stream();
    auto batch = stream.Next();
    CHECK(batch && batch->num_rows() == 1);
    ExportArray(*batch, &output_schema, &output);
    CHECK(!stream.Next());
    session.Close(); runtime->Close();
  }
  int64_t answer;
  std::memcpy(&answer, output.children[0]->buffers[1], sizeof(answer));
  CHECK(answer == 7);
  CHECK(std::strcmp(output_schema.children[0]->name, "sum") == 0);
  output.release(&output); output_schema.release(&output_schema);
}

int main() {
  DateQuery();
  AggregateStages();
  int64_t values[]{1, 600, 2, 3}; const uint8_t validity = 11;
  const void* buffers[]{&validity, values};
  ArrowSchema schema{"l", "x", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr,
    [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray array{4, 1, 0, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* a) { a->release = nullptr; }, nullptr};
  ArrowSchema output_schema{}, group_schema{}; ArrowArray output{}, groups{};
  {
    auto input = quixote::ImportArray(&schema, &array);
    auto runtime = MakeConsumerRuntime({1, 1, 65536});
    quixote::Session session(runtime, 32768);
    auto difference = session.FromTable(quixote::Table::FromBatches(input.schema(), {input}))
      .Filter(quixote::Col("x").IsNotNull().And(quixote::Col("x").NotEqual(quixote::Lit(int64_t{600}))))
      .Filter(quixote::Col("x").IsNull().Or(quixote::Col("x").Equal(quixote::Lit(int64_t{600})).Not()))
      .Select({quixote::Lit(int64_t{10}).Subtract(quixote::Col("x")).Alias("difference")});
    CHECK(difference.schema().fields[0].name == "difference");
    CHECK(difference.schema().fields[0].type == quixote::Type::Int64);
    auto difference_result = difference.Collect();
    CHECK(difference_result.num_rows() == 2);
    ArrowSchema difference_schema{}; ArrowArray difference_array{};
    quixote::ExportArray(difference_result.batches()[0], &difference_schema, &difference_array);
    const auto* data = difference_array.children[0];
    int64_t first_difference, second_difference;
    std::memcpy(&first_difference, data->buffers[1], 8);
    std::memcpy(&second_difference, static_cast<const char*>(data->buffers[1]) + 8, 8);
    CHECK(first_difference == 9 && second_difference == 7);
    difference_array.release(&difference_array); difference_schema.release(&difference_schema);
    auto grouped = session.FromTable(quixote::Table::FromBatches(input.schema(), {input}))
      .GroupBy({quixote::Col("x").Less(quixote::Lit(int64_t{512})).Alias("small")},
        {quixote::Col("x").Sum().Alias("sum"), quixote::CountRows().Alias("rows")}).Collect();
    CHECK(grouped.num_rows() == 3 && grouped.batches().size() == 1);
    quixote::ExportArray(grouped.batches()[0], &group_schema, &groups);
    auto stream = session.FromTable(quixote::Table::FromBatches(input.schema(), {input}))
      .Filter(quixote::Col("x").Less(quixote::Lit(int64_t{512})))
      .Select({quixote::Col("x").Add(quixote::Lit(int64_t{10})).Alias("value")}).Stream();
    auto batch = stream.Next(); CHECK(batch);
    quixote::ExportArray(*batch, &output_schema, &output);
    stream.Close(); session.Close(); runtime->Close();
  }
  CHECK(output.length == 2);
  const auto* column = output.children[0];
  int64_t first, second;
  std::memcpy(&first, column->buffers[1], 8);
  std::memcpy(&second, static_cast<const char*>(column->buffers[1]) + 8, 8);
  CHECK(first == 11 && second == 13);
  CHECK(std::strcmp(output_schema.children[0]->name, "value") == 0);
  output.release(&output); output_schema.release(&output_schema);
  unsigned seen = 0;
  const auto* key = groups.children[0];
  const auto* sum = groups.children[1];
  const auto* count = groups.children[2];
  for (int row = 0; row < groups.length; ++row) {
    const bool valid = (static_cast<const uint8_t*>(key->buffers[0])[0] >> row) & 1;
    const bool small = (static_cast<const uint8_t*>(key->buffers[1])[0] >> row) & 1;
    int64_t total, n;
    std::memcpy(&total, static_cast<const char*>(sum->buffers[1]) + row * 8, 8);
    std::memcpy(&n, static_cast<const char*>(count->buffers[1]) + row * 8, 8);
    const auto id = !valid ? 0 : small ? 1 : 2;
    CHECK(!(seen & (1u << id))); seen |= 1u << id;
    CHECK(n == (id == 1 ? 2 : 1));
    CHECK(((static_cast<const uint8_t*>(sum->buffers[0])[0] >> row) & 1) == valid);
    if (valid) CHECK(total == (small ? 4 : 600));
  }
  CHECK(seen == 7 && std::strcmp(group_schema.children[0]->name, "small") == 0);
  groups.release(&groups); group_schema.release(&group_schema);
}
