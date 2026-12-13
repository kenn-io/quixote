// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/query.h"

// A small table caps the query at one context. A source supplies the same
// batches in order while letting the query use all requested contexts.
class BatchesSource final : public quixote::BatchSource {
 public:
  explicit BatchesSource(const quixote::Table& table)
      : schema_(table.schema()), batches_(table.batches().begin(), table.batches().end()) {}
  const quixote::Schema& schema() const override { return schema_; }
  std::optional<quixote::Batch> Next() override {
    if (next_ == batches_.size()) return {};
    return batches_[next_++];
  }
  void RequestCancel() noexcept override {}
 private:
  quixote::Schema schema_;
  std::vector<quixote::Batch> batches_;
  std::size_t next_ = 0;
};
