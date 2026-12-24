// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cctype>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string_view>

using namespace quixote;

// SQL names that differ only in case are the same name.
bool SameName(std::string_view a, std::string_view b) {
  return std::ranges::equal(a, b, [](unsigned char x, unsigned char y) { return std::tolower(x) == std::tolower(y); });
}

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  // A real host would ask its own catalog here and return, for example, a query
  // from Session::FromSource. This one knows a single table.
  session.RegisterCatalog("shop", [](const BindContext& context, std::string_view schema,
                                     std::string_view table) -> std::optional<Query> {
    std::cout << "lookup: " << schema << '.' << table << '\n';
    if (!SameName(schema, "eu") || !SameName(table, "orders")) return std::nullopt;
    return context.session().Sql("SELECT * FROM (VALUES (1, 20), (2, 35)) AS t(id, amount)");
  });

  const auto result = session.Sql("SELECT sum(amount) AS total FROM shop.eu.orders").Collect();
  ArrowSchema schema{};
  ArrowArray array{};
  ExportArray(result.batches().front(), &schema, &array);
  const auto* totals = array.children[0];
  std::cout << "total=" << static_cast<const int64_t*>(totals->buffers[1])[totals->offset] << '\n';
  array.release(&array);
  schema.release(&schema);
}
