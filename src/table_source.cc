// SPDX-License-Identifier: MIT
#include "table_source.h"
#include "pipeline.h"
#include "quixote/error.h"
#include <algorithm>
#include <mutex>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
std::string Describe(const Schema& schema, std::size_t column) {
  if (column >= schema.fields.size()) return "missing";
  const auto& field = schema.fields[column];
  return "'" + field.name + "' " + field.type.ToString() + (field.nullable ? "" : " not null");
}

void CheckSchema(const Schema& expected, const Schema& actual) {
  if (actual == expected) return;
  std::string message = "table source schema differs from the requested columns";
  for (std::size_t i = 0; i < std::max(expected.fields.size(), actual.fields.size()); ++i) {
    const auto want = Describe(expected, i), got = Describe(actual, i);
    if (want == got) continue;
    throw EngineError(ErrorCode::Type, message + ": column " + std::to_string(i) + " is " + got +
                                           ", expected " + want);
  }
  throw EngineError(ErrorCode::Type, message + " in its metadata");
}

class OpenedSource final : public BatchSource {
 public:
  OpenedSource(Schema schema, ScanRequest request, std::shared_ptr<const OpenSource> open)
      : schema_(std::move(schema)), request_(std::move(request)), open_(std::move(open)) {}
  const Schema& schema() const override { return schema_; }

  std::optional<Batch> Next() override {
    if (!open_) return {};
    std::optional<Batch> batch;
    try {
      if (!source_) Open();
      batch = source_->Next();
      if (batch) CheckSchema(schema_, batch->schema());
    } catch (...) {
      Drop();
      throw;
    }
    if (!batch) Drop();
    return batch;
  }

  void RequestCancel() noexcept override {
    // Next() can end the read while the host handles this call. As in Drop().
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    {
      std::lock_guard lock(mutex_);
      if (std::exchange(cancelled_, true)) return;
      open = open_;
      source = source_;
    }
    if (source) source->RequestCancel();
  }

 private:
  void CheckCancelled() const {
    if (cancelled_) throw EngineError(ErrorCode::Cancelled, "table source cancelled");
  }

  void Open() {
    {
      std::lock_guard lock(mutex_);
      CheckCancelled();
    }
    auto source = (*open_)(request_);
    if (!source) throw EngineError(ErrorCode::Invalid, "table source returned no batch source");
    if (!Input::Claim(*source))
      throw EngineError(ErrorCode::Invalid, "table source returned a batch source that is already in use");
    CheckSchema(schema_, source->schema());
    // A cancel that came during the open found no source to pass on to. Either
    // this check sees it, or it sees the source.
    std::lock_guard lock(mutex_);
    CheckCancelled();
    source_ = std::move(source);
  }

  // Ends the read. The host's destructors run without the lock, the source's
  // before those of the captures of `open`, which it may refer to.
  void Drop() noexcept {
    std::shared_ptr<const OpenSource> open;
    std::shared_ptr<BatchSource> source;
    std::lock_guard lock(mutex_);
    open.swap(open_);
    source.swap(source_);
  }

  const Schema schema_;
  const ScanRequest request_;
  // Next() alone changes these two. It reads them without the lock, since the
  // engine makes one call at a time.
  std::shared_ptr<const OpenSource> open_;
  std::shared_ptr<BatchSource> source_;
  std::mutex mutex_;  // Guards cancelled_ and changes to open_ and source_.
  bool cancelled_ = false;
};
}  // namespace

std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, std::vector<std::size_t> columns,
                                             std::shared_ptr<const OpenSource> open) {
  Schema narrowed{{}, schema.metadata};
  narrowed.fields.reserve(columns.size());
  for (const auto column : columns) narrowed.fields.push_back(schema.fields[column]);
  return std::make_shared<OpenedSource>(std::move(narrowed), ScanRequest{std::move(columns)}, std::move(open));
}
}  // namespace quixote::detail
