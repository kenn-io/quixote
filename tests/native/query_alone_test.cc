// SPDX-License-Identifier: MIT
// A query whose limit nobody has set gets more than a quarter of the memory before it goes to disk or fails, if it is alone and the
// machine has it. No other query may wait for ever, fail or get less because of that, and a limit that is set stays what it is.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "host_defaults.h"
#include "query.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-query-alone");
};

// What the system says in these tests about the memory that is left.
struct Machine {
  static constexpr uint64_t kNoAnswer = UINT64_MAX;
  explicit Machine(uint64_t bytes = uint64_t{1} << 40) {
    left = bytes;
    AvailableMemoryForTests() = [] () noexcept -> std::optional<uint64_t> {
      ++asked;
      const auto bytes = left.load();
      return bytes == kNoAnswer ? std::nullopt : std::optional(bytes);
    };
  }
  ~Machine() { AvailableMemoryForTests() = nullptr; }
  static inline std::atomic<uint64_t> left{0};
  static inline std::atomic<int> asked{0};
};

constexpr uint64_t kMiB = 1 << 20;
const std::string kGroups = "SELECT u, count(*) AS n, sum(v) AS s FROM t GROUP BY u";
struct Rows {
  Rows(size_t threads, uint64_t limit, bool disk = true, size_t rows = 200'000)
      : runtime(MakeTestRuntime({threads, 2, limit, disk ? directory.path : std::filesystem::path()})), usual(runtime, limit / 4), set(runtime, limit / 4) {
    RuntimeAccess::LetQueriesGrow(usual);
    Session maker(MakeTestRuntime({4, 1, uint64_t{2} << 30}), uint64_t{1} << 30);
    const auto table = maker.Sql("SELECT range AS v, range * 7046029 % 1000000007 AS u, 'text ' || (range * 7919 % " + std::to_string(rows) + ") AS t FROM range(" + std::to_string(rows) + ")").Collect();
    for (auto* session : {&usual, &set}) session->RegisterTable("t", table);
  }
  struct Ran {
    std::optional<RowSums> sums;  // Nothing if there was not enough memory.
    uint64_t written = 0, reserved = 0;
  };
  Ran Run(const Session& session, const std::string& sql, std::optional<uint64_t> limit = {}) const {
    Ran out;
    try {
      const auto table = session.Sql(sql).Collect({.memory_limit = limit, .profile = true});
      out.sums.emplace();
      for (const auto& batch : table.batches()) out.sums->Add(batch);
      out.written = table.profile()->total_spilled_bytes;
      out.reserved = table.profile()->peak_reserved_bytes;
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
    return out;
  }
  const Directory directory;
  const std::shared_ptr<Runtime> runtime;
  Session usual, set;  // The second one has the same limit, but somebody has asked for it.
};

const std::map<std::string, std::string> kKinds{
    {"groups", kGroups},
    {"groups of a text", "SELECT t, count(*) AS n, sum(v) AS s FROM t GROUP BY t"},
    {"sets", "SELECT count(DISTINCT u) AS u, count(*) AS n FROM t"},
    {"sort", "SELECT u, v, t FROM t ORDER BY u"},
    {"join", "SELECT a.v, b.v AS w, b.t FROM t AS a JOIN t AS b ON a.u = b.u"},
    {"window", "SELECT v, row_number() OVER (PARTITION BY v % 1000 ORDER BY u) AS r, t FROM t"}};
}  // namespace

int main() {
  const Machine machine;
  for (const auto& [name, sql] : kKinds)
    for (const bool disk : {true, false})
      for (const uint64_t mib : {32, 48, 64, 96, 128, 192, 256}) {
        Rows rows(4, mib * kMiB, disk);
        const auto set = rows.Run(rows.set, sql), usual = rows.Run(rows.usual, sql);
        std::fprintf(stderr, "%-18s %-7s %4zu MiB: set %s written %7zu KiB | usual %s written %7zu KiB, reserved %zu KiB\n", name.c_str(), disk ? "disk" : "no disk", size_t(mib), set.sums ? "ok  " : "FAIL",
                     size_t(set.written >> 10), usual.sums ? "ok  " : "FAIL", size_t(usual.written >> 10), size_t(usual.reserved >> 10));
        if (set.sums) CHECK(usual.sums && usual.sums->SameRows(*set.sums));
      }
}
