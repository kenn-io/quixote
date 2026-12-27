// SPDX-License-Identifier: MIT
#include <iostream>
#include "check.h"
#include "quixote/runtime.h"
#include "quixote/query.h"
#include "quixote/error.h"

int main() {
  try {
    // Small limits, but far above what the query needs. That is about 2 KiB, more or less with each standard library.
    auto runtime = quixote::Runtime::Make({2, 1, 64 << 10, std::filesystem::canonical(std::filesystem::temp_directory_path()), 1024});
    quixote::Session session(runtime, 32 << 10);
    const quixote::Schema schema{{{"x", quixote::Type::Int64, true, {}}}, {{"source", "consumer"}}};
    auto result = session.FromTable(quixote::Table::FromBatches(schema, {}))
        .Select({quixote::CountRows().Alias("rows")}).Collect();
    CHECK(result.num_rows() == 1);
    CHECK(result.schema().fields[0].name == "rows");
    CHECK(!result.schema().fields[0].nullable);
    CHECK(result.schema().metadata == schema.metadata);
    session.Close();
    runtime->Close();
    runtime->Close();
    bool rejected = false;
    try { quixote::Session invalid(runtime, 1024); }
    catch (const quixote::EngineError& error) {
      rejected = error.code() == quixote::ErrorCode::Invalid;
    }
    CHECK(rejected);
    const auto stats = runtime->stats();
    CHECK(stats.active_reserved_bytes == 0 && stats.working_live_bytes == 0);
    CHECK(stats.peak_working_bytes > 0 && stats.peak_working_bytes <= stats.peak_reserved_bytes);
    CHECK(stats.spilled_bytes == 0 && stats.peak_spilled_bytes == 0 && stats.total_spilled_bytes == 0);
    CHECK(stats.held_bytes > 0 && stats.held_bytes <= stats.peak_held_bytes);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
