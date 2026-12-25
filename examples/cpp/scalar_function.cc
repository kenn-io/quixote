// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string_view>
#include <vector>

using namespace quixote;

// A batch in Arrow's C layout. Its pointers are valid as long as this lives.
struct Exported {
  explicit Exported(const Batch& batch) { ExportArray(batch, &schema, &array); }
  ~Exported() {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
  Exported(const Exported&) = delete;
  Exported& operator=(const Exported&) = delete;
  ArrowSchema schema{};
  ArrowArray array{};
};

// The answers to one call in Arrow's C layout. It owns them until Quixote releases it.
struct Answers {
  std::vector<int64_t> values;
  std::vector<uint8_t> valid;
  const void* buffers[2];
  const void* no_nulls = nullptr;
  ArrowArray column;
  ArrowArray* columns[1];
};

// Counts the exclamation marks in a text. A real function would send the texts to a
// service here, over a connection that it borrows for the call.
class Excitement : public FunctionEvaluator {
 public:
  Batch Evaluate(const Batch& arguments) override {
    auto answers = std::make_unique<Answers>();
    int64_t rows = 0;
    {
      const Exported input(arguments);
      const auto& text = *input.array.children[0];
      const auto* valid = static_cast<const uint8_t*>(text.buffers[0]);
      const auto* offsets = static_cast<const int32_t*>(text.buffers[1]) + text.offset;
      const auto* bytes = static_cast<const char*>(text.buffers[2]);
      rows = text.length;
      answers->values.resize(rows);
      answers->valid.resize((rows + 7) / 8);
      for (int64_t i = 0; i < rows; ++i) {
        const auto at = text.offset + i;
        if (valid && !(valid[at / 8] >> (at % 8) & 1)) continue;  // The answer for a null is null.
        const std::string_view row(bytes + offsets[i], offsets[i + 1] - offsets[i]);
        answers->values[i] = std::ranges::count(row, '!');
        answers->valid[i / 8] |= 1 << (i % 8);
      }
    }

    answers->buffers[0] = answers->valid.data();
    answers->buffers[1] = answers->values.data();
    answers->column = {rows, -1, 0, 2, 0, answers->buffers, nullptr, nullptr,
                       [](ArrowArray* a) noexcept { a->release = nullptr; }, nullptr};
    answers->columns[0] = &answers->column;
    ArrowSchema field{"l", "answer", nullptr, ARROW_FLAG_NULLABLE, 0, nullptr, nullptr,
                      [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr};
    ArrowSchema* fields[] = {&field};
    ArrowSchema schema{"+s", "", nullptr, 0, 1, fields, nullptr,
                       [](ArrowSchema* s) noexcept { s->release = nullptr; }, nullptr};
    ArrowArray array{rows, 0, 0, 1, 1, &answers->no_nulls, answers->columns, nullptr,
                     [](ArrowArray* a) noexcept {
                       delete static_cast<Answers*>(a->private_data);
                       a->release = nullptr;
                     }, answers.get()};
    answers.release();
    try {
      return ImportArray(&schema, &array);
    } catch (...) {
      // A failed import leaves both structs with the caller.
      if (array.release) array.release(&array);
      if (schema.release) schema.release(&schema);
      throw;
    }
  }

  // Evaluate() never waits here. A function that waits must stop waiting and return.
  void RequestCancel() noexcept override {}
};

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  // `open` could connect here. The request has a token that says when to give up.
  session.RegisterFunction("acme_excitement", {
      .arguments = {Type::Utf8},
      .result = Type::Int64,
      .open = [](const CallRequest&) { return std::make_shared<Excitement>(); }});

  const auto result = session.Sql(
      "SELECT max(acme_excitement(review)) AS most "
      "FROM (VALUES (1, 'Great!!'), (2, 'It works.'), (3, NULL)) AS reviews(id, review)").Collect();
  const Exported row(result.batches().front());
  const auto* most = row.array.children[0];
  std::cout << "most=" << static_cast<const int64_t*>(most->buffers[1])[most->offset] << '\n';
}
