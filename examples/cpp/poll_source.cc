// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace quixote;

// A single Int64 column batch exported via Arrow C Data.
Batch MakeInt64Batch(std::vector<int64_t> values) {
  struct Holder {
    std::vector<int64_t> data;
    const void* buffers[2]{nullptr, nullptr};
    const void* no_nulls = nullptr;
    ArrowArray child{};
    ArrowArray* children[1]{&child};
  };
  auto holder = std::make_unique<Holder>();
  holder->data = std::move(values);
  holder->buffers[1] = holder->data.data();
  const auto rows = static_cast<int64_t>(holder->data.size());
  const auto no_release = [](auto* released) noexcept { released->release = nullptr; };
  holder->child = {rows, 0, 0, 2, 0, holder->buffers, nullptr, nullptr, no_release, nullptr};
  ArrowSchema child_schema{"l", "x", nullptr, 0, 0, nullptr, nullptr, no_release, nullptr};
  ArrowSchema* schema_children[1]{&child_schema};
  ArrowSchema schema{"+s", "", nullptr, 0, 1, schema_children, nullptr, no_release, nullptr};
  ArrowArray array{rows, 0, 0, 1, 1, &holder->no_nulls, holder->children, nullptr,
                   [](ArrowArray* a) noexcept {
                     delete static_cast<Holder*>(a->private_data);
                     a->release = nullptr;
                   },
                   holder.get()};
  holder.release();
  try {
    return ImportArray(&schema, &array);
  } catch (...) {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
    throw;
  }
}

// Non-blocking source driven by an external producer thread.
class ChannelSource final : public PollBatchSource {
 public:
  explicit ChannelSource(Schema schema) : schema_(std::move(schema)) {}
  const Schema& schema() const override { return schema_; }

  void Push(Batch batch) {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      ready_.push_back(std::move(batch));
      wake = std::move(wake_);
    }
    wake.Wake();
  }

  void Finish() {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      eof_ = true;
      wake = std::move(wake_);
    }
    wake.Wake();
  }

  BatchPoll PollNext(SourceWake wake) override {
    std::lock_guard lock(mu_);
    if (!ready_.empty()) {
      auto batch = std::move(ready_.front());
      ready_.pop_front();
      return batch;
    }
    if (eof_) return BatchEnd{};
    wake_ = std::move(wake);
    return BatchPending{};
  }

  void RequestCancel() noexcept override {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      eof_ = true;
      wake = std::move(wake_);
    }
    wake.Wake();
  }

 private:
  Schema schema_;
  std::mutex mu_;
  std::deque<Batch> ready_;
  SourceWake wake_;
  bool eof_ = false;
};

int main() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);

  auto source = std::make_shared<ChannelSource>(schema);
  // Set a low per-query memory limit when many poll queries may wait at once.
  ExecutionOptions options;
  options.memory_limit = 128 * 1024;
  auto stream = session.FromSource(source).GroupBy({}, {Col("x").Sum().Alias("total")}).Stream(options);

  std::thread producer([&] {
    source->Push(MakeInt64Batch({10, 20}));
    source->Push(MakeInt64Batch({12}));
    source->Finish();
  });

  if (auto batch = stream.Next()) {
    ArrowSchema out_schema{};
    ArrowArray out_array{};
    ExportArray(*batch, &out_schema, &out_array);
    std::cout << "total=" << static_cast<const int64_t*>(out_array.children[0]->buffers[1])[out_array.children[0]->offset]
              << '\n';
    out_array.release(&out_array);
    out_schema.release(&out_schema);
  }
  producer.join();
}
