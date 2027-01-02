// SPDX-License-Identifier: MIT
#include <arrow/api.h>
#include <quixote/arrow.h>
#include <quixote/error.h>
#include "check.h"
#include <iostream>

using namespace quixote;

std::shared_ptr<arrow::RecordBatch> Input() {
  arrow::Int64Builder x, y;
  CHECK(x.AppendValues({1, 600, 2, 3}).ok());
  CHECK(y.Append(10).ok()); CHECK(y.Append(20).ok());
  CHECK(y.AppendNull().ok()); CHECK(y.Append(30).ok());
  auto xs = x.Finish().ValueOrDie(), ys = y.Finish().ValueOrDie();
  return arrow::RecordBatch::Make(arrow::schema({arrow::field("x", arrow::int64()),
                                               arrow::field("y", arrow::int64())}), 4, {xs, ys});
}

void AdapterRoundTrip() {
  auto original = Input();
  auto native = FromArrow(original);
  auto roundtrip = ToArrow(native);
  CHECK(roundtrip->Equals(*original));
  CHECK(roundtrip->column(0)->data()->buffers[1]->data() == original->column(0)->data()->buffers[1]->data());
  auto sliced = ToArrow(FromArrow(original->Slice(1, 2)));
  CHECK(sliced->Equals(*original->Slice(1, 2)));
  std::shared_ptr<arrow::RecordBatch> retained;
  {
    auto runtime = Runtime::Make({1, 1, 65536});
    Session session(runtime, 32768);
    auto input_reader = arrow::RecordBatchReader::Make({original}, original->schema()).ValueOrDie();
    auto query = session.FromSource(FromArrow(input_reader)).Filter(Col("x").Less(Lit(int64_t{512})))
        .Select({Col("x").Add(Col("y")).Alias("z")});
    auto reader = ToArrow(query.Stream());
    input_reader.reset(); original.reset();
    CHECK(reader->ReadNext(&retained).ok() && retained);
    std::shared_ptr<arrow::RecordBatch> end;
    CHECK(reader->ReadNext(&end).ok() && !end);
    CHECK(reader->Close().ok());
    session.Close(); runtime->Close();
  }
  CHECK(retained->schema()->field(0)->name() == "z");
  auto values = std::static_pointer_cast<arrow::Int64Array>(retained->column(0));
  CHECK(values->length() == 3 && values->Value(0) == 11 && values->IsNull(1) && values->Value(2) == 33);
}

class FailingReader : public arrow::RecordBatchReader {
 public:
  std::shared_ptr<arrow::Schema> schema() const override { return schema_; }
  arrow::Status ReadNext(std::shared_ptr<arrow::RecordBatch>* out) override {
    *out = nullptr;
    return arrow::Status::IOError("official reader failure");
  }
 private:
  std::shared_ptr<arrow::Schema> schema_ = arrow::schema({arrow::field("x", arrow::int64())});
};
void FailureBoundaries() {
  auto runtime = Runtime::Make({1, 1, 65536}); Session session(runtime, 32768);
  auto reader = ToArrow(session.FromSource(FromArrow(std::make_shared<FailingReader>())).Stream());
  std::shared_ptr<arrow::RecordBatch> out;
  auto status = reader->ReadNext(&out);
  CHECK(!status.ok() && !out && status.ToString().find("official reader failure") != std::string::npos);
  CHECK(reader->Close().ok());
  CHECK(runtime->stats().active_reserved_bytes == 0);
  bool rejected = false;
  try { FromArrow(std::shared_ptr<arrow::RecordBatch>{}); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
  CHECK(rejected);
  auto batch = arrow::RecordBatch::Make(arrow::schema({arrow::field("s", arrow::null())}), 1, {std::make_shared<arrow::NullArray>(1)});
  rejected = false;
  try { FromArrow(batch); }
  catch (const EngineError& e) { rejected = e.code() == ErrorCode::NotImplemented; }
  CHECK(rejected && batch->ValidateFull().ok());
}
int main() {
  try { AdapterRoundTrip(); FailureBoundaries(); }
  catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
