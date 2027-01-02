// SPDX-License-Identifier: MIT
// TIME values from Arrow and Parquet must stay within [0, TicksPerDay).
#include <cstdint>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "check.h"
#include "parquet_kinds.h"
#include "quixote/arrow.h"
#include "quixote/interchange.h"
#include "quixote/parquet.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "temporal.h"

using namespace quixote;
using namespace quixote::test;

namespace {
template <class Word>
struct OwnedTimeArray {
  std::vector<Word> values;
  std::vector<uint8_t> validity;
  const void* buffers[2]{};
  ArrowArray child{};
  ArrowArray* children[1]{&child};
  ArrowSchema child_schema{};
  ArrowSchema* schema_children[1]{&child_schema};
  const void* root_buffers[1]{nullptr};
};

template <class Word>
std::pair<ArrowSchema, ArrowArray> MakeArrowTimeBatch(const char* format, std::vector<Word> values,
                                                      std::vector<uint8_t> validity = {}, int64_t offset = 0,
                                                      int64_t length = -1) {
  auto state = std::make_unique<OwnedTimeArray<Word>>();
  state->values = std::move(values);
  state->validity = std::move(validity);
  state->buffers[0] = state->validity.empty() ? nullptr : state->validity.data();
  state->buffers[1] = state->values.data();
  const int64_t total = static_cast<int64_t>(state->values.size());
  const int64_t len = length < 0 ? total - offset : length;
  state->child = ArrowArray{
      .length = len,
      .null_count = state->validity.empty() ? 0 : -1,
      .offset = offset,
      .n_buffers = 2,
      .n_children = 0,
      .buffers = state->buffers,
      .children = nullptr,
      .dictionary = nullptr,
      .release = [](ArrowArray* a) { a->release = nullptr; },
      .private_data = nullptr,
  };
  state->child_schema = ArrowSchema{
      .format = format,
      .name = "t",
      .metadata = nullptr,
      .flags = ARROW_FLAG_NULLABLE,
      .n_children = 0,
      .children = nullptr,
      .dictionary = nullptr,
      .release = [](ArrowSchema* s) { s->release = nullptr; },
      .private_data = nullptr,
  };

  auto* raw = state.release();
  ArrowSchema root_schema{
      .format = "+s",
      .name = "",
      .metadata = nullptr,
      .flags = 0,
      .n_children = 1,
      .children = raw->schema_children,
      .dictionary = nullptr,
      .release = [](ArrowSchema* s) { s->release = nullptr; },
      .private_data = nullptr,
  };
  ArrowArray root_array{
      .length = len,
      .null_count = 0,
      .offset = 0,
      .n_buffers = 1,
      .n_children = 1,
      .buffers = raw->root_buffers,
      .children = raw->children,
      .dictionary = nullptr,
      .release =
          [](ArrowArray* a) {
            delete static_cast<OwnedTimeArray<Word>*>(a->private_data);
            a->release = nullptr;
          },
      .private_data = raw,
  };
  return {root_schema, root_array};
}

template <class Word>
void ExpectArrowRejects(const char* format, std::vector<Word> values, std::vector<uint8_t> validity = {},
                        int64_t offset = 0, int64_t length = -1) {
  auto [schema, array] = MakeArrowTimeBatch<Word>(format, std::move(values), std::move(validity), offset, length);
  bool threw = false;
  try {
    (void)ImportArray(&schema, &array);
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    CHECK(std::string(e.what()).find("TIME values must be within a day") != std::string::npos);
    threw = true;
  }
  if (array.release) array.release(&array);
  if (schema.release) schema.release(&schema);
  CHECK(threw);
}

template <class Word>
void ExpectArrowAccepts(const char* format, std::vector<Word> values, std::vector<uint8_t> validity = {},
                        int64_t offset = 0, int64_t length = -1) {
  const size_t expected = length < 0 ? values.size() - static_cast<size_t>(offset) : static_cast<size_t>(length);
  auto [schema, array] = MakeArrowTimeBatch<Word>(format, std::move(values), std::move(validity), offset, length);
  auto batch = ImportArray(&schema, &array);
  CHECK(batch.num_rows() == expected);
  if (schema.release) schema.release(&schema);
}

void ArrowTopLevelTimeValidation() {
  // TIME32 seconds: [0, 86400)
  ExpectArrowAccepts<int32_t>("tts", {0, 86399});
  ExpectArrowRejects<int32_t>("tts", {-1});
  ExpectArrowRejects<int32_t>("tts", {86400});

  // TIME32 milliseconds: [0, 86400000)
  ExpectArrowAccepts<int32_t>("ttm", {0, 86399999});
  ExpectArrowRejects<int32_t>("ttm", {-5});
  ExpectArrowRejects<int32_t>("ttm", {86400000});

  // TIME64 microseconds: [0, 86400000000)
  ExpectArrowAccepts<int64_t>("ttu", {0, 86399999999LL});
  ExpectArrowRejects<int64_t>("ttu", {-5});
  ExpectArrowRejects<int64_t>("ttu", {86400000000LL});
  ExpectArrowRejects<int64_t>("ttu", {86800999950LL});

  // TIME64 nanoseconds: [0, 86400000000000)
  ExpectArrowAccepts<int64_t>("ttn", {0, 86399999999999LL});
  ExpectArrowRejects<int64_t>("ttn", {-1});
  ExpectArrowRejects<int64_t>("ttn", {86400000000000LL});

  // Null slots with out-of-range underlying bytes are accepted; non-null out-of-range fails.
  ExpectArrowAccepts<int64_t>("ttu", {0, 86800999950LL, -5}, {0b00000001});
  ExpectArrowRejects<int64_t>("ttu", {0, 86800999950LL, -5}, {0b00000011});

  // Sliced arrays: out-of-range outside the visible slice is ignored; inside the slice fails.
  ExpectArrowAccepts<int64_t>("ttu", {-5, 0, 86399999999LL, 86800999950LL}, {}, 1, 2);
  ExpectArrowRejects<int64_t>("ttu", {-5, 0, 86399999999LL, 86800999950LL}, {}, 1, 3);
}

void ArrowStreamPassThroughRejects() {
  struct SingleBatchStream {
    ArrowSchema schema{};
    ArrowArray array{};
    bool sent = false;
  };
  auto state = std::make_unique<SingleBatchStream>();
  std::tie(state->schema, state->array) = MakeArrowTimeBatch<int64_t>("ttu", {0, 86800999950LL});
  ArrowArrayStream stream{
      .get_schema =
          [](ArrowArrayStream* s, ArrowSchema* out) {
            auto* st = static_cast<SingleBatchStream*>(s->private_data);
            *out = st->schema;
            out->release = [](ArrowSchema* sch) { sch->release = nullptr; };
            return 0;
          },
      .get_next =
          [](ArrowArrayStream* s, ArrowArray* out) {
            auto* st = static_cast<SingleBatchStream*>(s->private_data);
            if (st->sent) {
              *out = ArrowArray{};
              return 0;
            }
            st->sent = true;
            *out = st->array;
            st->array.release = nullptr;
            return 0;
          },
      .get_last_error = [](ArrowArrayStream*) -> const char* { return nullptr; },
      .release =
          [](ArrowArrayStream* s) {
            auto* st = static_cast<SingleBatchStream*>(s->private_data);
            if (st->array.release) st->array.release(&st->array);
            if (st->schema.release) st->schema.release(&st->schema);
            delete st;
            s->release = nullptr;
          },
      .private_data = state.release(),
  };

  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto query = session.FromSource(ImportStream(&stream)).Select({Col("t")});
  bool threw = false;
  try {
    (void)query.Collect();
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    CHECK(std::string(e.what()).find("TIME values must be within a day") != std::string::npos);
    threw = true;
  }
  CHECK(threw);
}

format::SchemaElement TimeElement(TimeUnit unit, bool optional) {
  const auto physical = unit == TimeUnit::Milli ? Physical::INT32 : Physical::INT64;
  auto col = PageType("t", physical, optional);
  col.logicalType.__set_TIME(Unit<format::TimeType>(unit, true));
  col.__isset.logicalType = true;
  return col;
}

void ExpectParquetRejects(const std::shared_ptr<const Bytes>& file, const std::string& sql = "SELECT * FROM t") {
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  session.RegisterQuery("t", ScanParquet(session, {InMemory(file, "bad_time.parquet")}));
  bool threw = false;
  try {
    (void)session.Sql(sql).Collect();
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Invalid);
    CHECK(std::string(e.what()).find("TIME values must be within a day") != std::string::npos);
    threw = true;
  }
  CHECK(threw);
}

void ParquetTimeValidation() {
  struct Case {
    TimeUnit unit;
    int64_t day;
    std::vector<int64_t> bad;
  };
  const std::vector<Case> cases{
      {TimeUnit::Milli, 86'400'000LL, {-1, -5, 86'400'000LL, 100'000'000LL}},
      {TimeUnit::Micro, 86'400'000'000LL, {-1, -5, 86'400'000'000LL, 86'800'999'950LL}},
      {TimeUnit::Nano, 86'400'000'000'000LL, {-1, 86'400'000'000'000LL}},
  };

  for (const auto& c : cases) {
    const auto encode = [&](int64_t v) {
      return c.unit == TimeUnit::Milli ? Raw(static_cast<int32_t>(v)) : Raw(v);
    };
    // Valid boundary values accepted (both required/borrowed PLAIN and nullable).
    for (const bool optional : {false, true}) {
      Values valid{encode(0), encode(c.day - 1)};
      if (optional) valid.emplace_back();
      auto file = MakeFile({{TimeElement(c.unit, optional), valid, Coding::Plain, 0, true}});
      auto runtime = MakeTestRuntime({1, 1, 32 << 20});
      Session session(runtime, 16 << 20);
      session.RegisterQuery("t", ScanParquet(session, {InMemory(file, "ok_time.parquet")}));
      CHECK(session.Sql("SELECT * FROM t").Collect().num_rows() == valid.size());
    }

    for (const int64_t bad : c.bad) {
      // PLAIN (required -> borrowed path, and optional -> decoded path), Dictionary, and Deltas.
      for (const bool optional : {false, true}) {
        Values vals{encode(0), encode(bad)};
        if (optional) vals.emplace_back();
        for (const Coding coding : {Coding::Plain, Coding::Dictionary, Coding::Deltas}) {
          auto file = MakeFile({{TimeElement(c.unit, optional), vals, coding, 0, true},
                                Integers("id", optional ? std::vector<int64_t>{1, 2, 3} : std::vector<int64_t>{1, 2})});
          ExpectParquetRejects(file, "SELECT t FROM t");
          // Selected-row path (filter on another column).
          ExpectParquetRejects(file, "SELECT t FROM t WHERE id = 2");
          // Metadata-only MIN/MAX must not bypass validation via out-of-range row group stats.
          ExpectParquetRejects(file, "SELECT min(t), max(t) FROM t");
        }
      }
    }
  }
}
}  // namespace

int main() {
  RUN(ArrowTopLevelTimeValidation());
  RUN(ArrowStreamPassThroughRejects());
  RUN(ParquetTimeValidation());
  std::cout << "time_range tests passed\n";
}
