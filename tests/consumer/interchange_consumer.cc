// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <cstring>
#include "check.h"

int main() {
  using namespace quixote;
  static_assert([]() constexpr {
    Type a = Type::Binary();
    Type b = a;
    Type c;
    c = b;
    Type d = std::move(c);
    a = Type::TimestampUtc();
    return b == Type::Binary() && d == Type::Binary() && a == Type::TimestampUtc() &&
           a != Type::TimestampUs() && Type::Int64.id() == TypeId::Int64 &&
           Type::Date64().id() == TypeId::kDate64 && Type::LargeUtf8().is_text() &&
           Type::LargeBinary().is_binary();
  }());
  auto list = Type::LargeList(Type::Int64);
  const auto item = Type::Struct({{"xs", list}});
  CHECK(item.fields()[0].type.value_field().type == Type::Int64);
  int schemas = 0, arrays = 0;
  ArrowSchema schema{"l", "x", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr,
    [](ArrowSchema* p) { ++*static_cast<int*>(p->private_data); p->release = nullptr; }, &schemas};
  const int64_t values[]{2, 1000, 7}; const uint8_t validity = 5;
  const void* buffers[]{&validity, values};
  ArrowArray array{3, 1, 0, 2, 0, buffers, nullptr, nullptr,
    [](ArrowArray* p) { ++*static_cast<int*>(p->private_data); p->release = nullptr; }, &arrays};
  ArrowArrayStream stream{};
  {
    auto input = ImportArray(&schema, &array);
    CHECK(!schema.release && !array.release);
    auto runtime = Runtime::Make({1, 1, 65536}); Session session(runtime, 32768);
    auto result = session.FromTable(Table::FromBatches(input.schema(), {input}))
      .Select({Col("x").Sum().Alias("total")}).Collect();
    ExportTable(result, &stream);
    runtime->Close();
  }
  CHECK(schemas == 1 && arrays == 1);
  ArrowSchema result_schema{}; ArrowArray result{}, end{};
  CHECK(stream.get_schema(&stream, &result_schema) == 0);
  CHECK(std::strcmp(result_schema.children[0]->name, "total") == 0);
  CHECK(stream.get_next(&stream, &result) == 0 && result.release);
  CHECK(stream.get_next(&stream, &end) == 0 && !end.release);
  stream.release(&stream);
  int64_t total;
  std::memcpy(&total, result.children[0]->buffers[1], 8);
  CHECK(total == 9);
  result_schema.release(&result_schema); result.release(&result);
}
