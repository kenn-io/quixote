// SPDX-License-Identifier: MIT
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <algorithm>
#include <atomic>
#include <cctype>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

using namespace quixote;

// SQL names that differ only in case are the same name.
bool IsPrices(std::string_view table) {
  return std::ranges::equal(table, std::string_view("prices"), {}, [](unsigned char c) { return std::tolower(c); });
}

// A catalog whose tables have versions. A real one would ask its server which one is the last.
class Shop : public Catalog {
 public:
  std::atomic<int64_t> last = 1;

  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Snapshot>(last); }

 private:
  // What one statement reads.
  class Snapshot : public CatalogTransaction {
   public:
    explicit Snapshot(int64_t version) : version_(version) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      return Read(context, name, version_);
    }
    std::optional<Query> ResolveTableAt(const BindContext& context, const TableName& name, const TableVersion& at) override {
      const Value& version = at.value();
      if (at.kind() != TableVersion::Kind::Number || version.as_int64() < 1 || version.as_int64() > version_)
        throw std::runtime_error("there is no version " + version.ToString());
      return Read(context, name, version.as_int64());
    }

   private:
    // The price goes up by 10 with each version.
    static std::optional<Query> Read(const BindContext& context, const TableName& name, int64_t version) {
      if (!IsPrices(name.table)) return std::nullopt;
      return context.session().Sql("SELECT 1 AS id, CAST(" + std::to_string(100 + 10 * version) + " AS BIGINT) AS price");
    }
    const int64_t version_;
  };
};

int64_t Number(const Table& table) {
  ArrowSchema schema{};
  ArrowArray array{};
  ExportArray(table.batches().front(), &schema, &array);
  const auto* numbers = array.children[0];
  const auto number = static_cast<const int64_t*>(numbers->buffers[1])[numbers->offset];
  array.release(&array);
  schema.release(&schema);
  return number;
}

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  const auto shop = std::make_shared<Shop>();
  session.RegisterCatalog("shop", shop);
  shop->last = 4;
  std::cout << "now=" << Number(session.Sql("SELECT price FROM shop.eu.prices").Collect()) << '\n';
  const auto change = session.Sql(
      "SELECT cur.price - old.price FROM shop.eu.prices AT (VERSION => 2) AS old JOIN shop.eu.prices AS cur ON old.id = cur.id");
  std::cout << "change=" << Number(change.Collect()) << '\n';
}
