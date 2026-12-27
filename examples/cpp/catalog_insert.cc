// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <vector>

using namespace quixote;

const Schema kOrders{{{"id", Type::Int64, false, {}}, {"amount", Type::Int64, false, {}}}, {}};

// The committed rows of the table `orders`. A real catalog would write files or send the rows to its server.
struct Orders {
  std::mutex mutex;
  std::vector<Batch> batches;
};

class Shop : public Catalog {
 public:
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(orders_); }

 private:
  // Collects the rows of one statement.
  class Writer : public TableWriter {
   public:
    explicit Writer(std::vector<Batch>& staged) : staged_(staged) {}
    void Insert(const Batch& rows) override { staged_.push_back(rows); }
    void Finish() override {}
    void Abandon() noexcept override {}

   private:
    std::vector<Batch>& staged_;
  };

  class Transaction : public CatalogTransaction {
   public:
    explicit Transaction(std::shared_ptr<Orders> orders) : orders_(std::move(orders)) {
      std::lock_guard lock(orders_->mutex);
      before_ = orders_->batches;
    }
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      if (name.table != "orders") return std::nullopt;
      return context.session().FromTable(Table::FromBatches(kOrders, before_));
    }
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName& name, WriteKind) override {
      if (name.table != "orders") return std::nullopt;
      // Both columns are NOT NULL and have no default, so each statement has to name both.
      return WriteTarget{.schema = kOrders, .open = [this](const WriteRequest&) { return std::make_shared<Writer>(staged_); }};
    }
    void Commit(const CancelToken&) override {
      std::lock_guard lock(orders_->mutex);
      orders_->batches.insert(orders_->batches.end(), staged_.begin(), staged_.end());
    }
    void Rollback() noexcept override { staged_.clear(); }

   private:
    const std::shared_ptr<Orders> orders_;
    std::vector<Batch> before_, staged_;
  };
  const std::shared_ptr<Orders> orders_ = std::make_shared<Orders>();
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
  session.RegisterCatalog("shop", std::make_shared<Shop>());
  session.Execute("INSERT INTO shop.eu.orders VALUES (1, 20), (2, 35)");
  const auto copied = session.Execute("INSERT INTO shop.eu.orders SELECT id + 2, amount * 2 FROM shop.eu.orders");
  std::cout << "copied=" << *copied.rows_affected << '\n';
  try {
    session.Execute("INSERT INTO shop.eu.orders VALUES (5, 10), (6, NULL)");
  } catch (const EngineError&) {
    std::cout << "refused, orders=" << Number(session.Sql("SELECT count(*) FROM shop.eu.orders").Collect()) << '\n';
  }
}
