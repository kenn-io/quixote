// SPDX-License-Identifier: MIT
// An installed SDK consumer writes and scans a Vortex file through Quixote::vortex.
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <quixote/vortex.h>
#include "check.h"
#include "runtime_factory.h"
#include <cstring>
#include <filesystem>
#include <unistd.h>

int main() {
  char pattern[] = "quixote-consumer-vortex-XXXXXX";
  CHECK(mkdtemp(pattern));
  const auto directory = std::filesystem::path(pattern);
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  const auto path = (directory / "values.vortex").string();
  auto runtime = MakeConsumerRuntime({2, 1, 16 << 20});
  quixote::Session session(runtime, 8 << 20);
  quixote::EnableVortexSql(session);
  session.Execute("COPY (SELECT 2 AS x UNION ALL SELECT 3 UNION ALL SELECT 37) TO '" + path + "' (FORMAT VORTEX)");
  const auto table = quixote::ScanVortex(session, path)
      .Select({quixote::Col("x").Sum().Alias("total")}).Collect();
  CHECK(table.num_rows() == 1);
  ArrowSchema schema{};
  ArrowArray array{};
  quixote::ExportArray(table.batches()[0], &schema, &array);
  int64_t total = 0;
  std::memcpy(&total, static_cast<const int64_t*>(array.children[0]->buffers[1]) + array.children[0]->offset, 8);
  array.release(&array);
  schema.release(&schema);
  CHECK(total == 42);
  return 0;
}
