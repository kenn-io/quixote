// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/sql.h>
#include <algorithm>
#include <cctype>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

using namespace quixote;

struct StoredTable {
  Schema schema;
  std::vector<Batch> batches;
};
using Tables = std::map<std::string, StoredTable>;

// Names that differ only in ASCII case are the same.
std::string Key(const TableName& name) {
  std::string key = std::string(name.schema) + "." + std::string(name.table);
  std::ranges::transform(key, key.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return key;
}

// A catalog that keeps its tables in memory. A real one would tell its server or write files.
class Shop : public Catalog {
 public:
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    std::lock_guard lock(mutex_);
    return std::make_shared<Transaction>(*this, tables_);
  }

 private:
  class Writer : public TableWriter {
   public:
    explicit Writer(std::vector<Batch>& staged) : staged_(staged) {}
    void Insert(const Batch& rows) override { staged_.push_back(rows); }
    void Finish() override {}
    void Abandon() noexcept override {}

   private:
    std::vector<Batch>& staged_;
  };

  // Reads `before_` and changes `after_`.
  class Transaction : public CatalogTransaction {
   public:
    Transaction(Shop& shop, const Tables& tables) : shop_(shop), before_(tables), after_(tables) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      const auto found = before_.find(Key(name));
      if (found == before_.end()) return std::nullopt;
      return context.session().FromTable(Table::FromBatches(found->second.schema, found->second.batches));
    }
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName& name, WriteKind) override {
      const auto found = after_.find(Key(name));
      if (found == after_.end()) return std::nullopt;
      auto& table = found->second;
      return WriteTarget{.schema = table.schema, .open = [&table](const WriteRequest& request) -> std::shared_ptr<TableWriter> {
        if (request.columns.size() < table.schema.fields.size())
          throw EngineError(ErrorCode::NotImplemented, "the shop has no defaults: name all columns");
        return std::make_shared<Writer>(table.batches);
      }};
    }
    bool CreateTable(const BindContext&, const TableName& name, const CreateTableRequest& request) override {
      if (after_.contains(Key(name)) && !request.or_replace) return false;
      after_[Key(name)] = {request.schema, {}};
      return true;
    }
    bool DropTable(const BindContext&, const TableName& name) override { return after_.erase(Key(name)) != 0; }
    void Commit(const CancelToken&) override {
      std::lock_guard lock(shop_.mutex_);
      // Another statement may have committed meanwhile. This one would undo that.
      if (shop_.version_ != version_) throw EngineError(ErrorCode::Invalid, "the shop has changed; run the statement again");
      shop_.tables_ = std::move(after_);
      ++shop_.version_;
    }

   private:
    Shop& shop_;
    const int version_ = shop_.version_;
    const Tables before_;
    Tables after_;
  };

  std::mutex mutex_;
  Tables tables_;
  int version_ = 0;
};

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  session.RegisterCatalog("shop", std::make_shared<Shop>());
  session.Execute("CREATE TABLE shop.eu.orders (id BIGINT NOT NULL, amount BIGINT)");
  session.Execute("INSERT INTO shop.eu.orders VALUES (1, 20), (2, 35), (3, 80)");
  const auto copied = session.Execute("CREATE TABLE shop.eu.large AS SELECT id, amount FROM shop.eu.orders WHERE amount > 30");
  std::cout << "large=" << *copied.rows_affected << '\n';
  session.Execute("DROP TABLE shop.eu.orders");
  session.Execute("DROP TABLE IF EXISTS shop.eu.orders");
  try {
    (void)session.Sql("SELECT * FROM shop.eu.orders");
  } catch (const EngineError&) {
    std::cout << "orders are gone\n";
  }
}
