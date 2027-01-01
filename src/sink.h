// SPDX-License-Identifier: MIT
#pragma once
#include "runtime.h"
#include "quixote/query.h"

namespace quixote::detail {
struct OutputState;
// Exclusively owned preparation contexts and one ordered I/O context. Consume the
// pipeline slot without exporting its buffers; all sink payloads stay in Q.
class QuerySink {
 public:
  virtual ~QuerySink() = default;
  virtual InvokeResult Prepare(QueryState&, OutputState&, std::size_t index) = 0;
  virtual InvokeResult Write(QueryState&, std::size_t context) = 0;
  virtual void RequestCancel() noexcept = 0;
};
struct SinkProducerBound;
struct SinkOverlap {
  size_t preparations = 0;
  uint64_t retained_rows = 0;
  std::function<uint64_t(const SinkProducerBound&, size_t, uint64_t)> working_bytes;
  const char* profile_name = "Write";
  const char* profile_detail = "";
  bool calls_application = false;  // Then it can wait for another query, see CallsApplication().
  uint64_t preparation_bytes = 0;  // If not zero, there can be more preparations, as long as they take a third of the memory at most.
  // Of each `part_rows` rows, `parts` preparations can work at once, such as one on each column of a row group. If it is known how many
  // rows come at most, there are no more of them than that.
  uint64_t part_rows = UINT64_MAX;
  size_t parts = 1;
  std::function<void(QueryBudget&)> before_step;  // Only for tests, which can replace the budget before anything takes memory.
};
using SinkFactory = std::function<std::shared_ptr<QuerySink>(const Schema&, std::shared_ptr<QueryBudget>, std::size_t preparations)>;

class SinkExecution {
 public:
  ~SinkExecution();
  SinkExecution(SinkExecution&&) noexcept;
  SinkExecution& operator=(SinkExecution&&) noexcept;
  bool WaitFor(std::chrono::milliseconds);
  std::optional<QueryProfile> Finish();
  void Cancel();
  // Cancels it from any thread, also while another one is in Finish().
  std::function<void()> Canceller() const;
  void Close();
 private:
  friend struct QueryAccess;
  explicit SinkExecution(std::unique_ptr<StreamData>);
  std::unique_ptr<StreamData> data_;
};
}  // namespace quixote::detail
