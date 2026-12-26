// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/interchange.h>
#include <quixote/sql.h>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using namespace quixote;

const Schema kOrders{{{"id", Type::Int64, false, {}}, {"amount", Type::Int64, false, {}}}, {}};
const Schema kImports{{{"number", Type::Int64, false, {}}}, {}};

// The rows of each table.
using Tables = std::map<std::string, std::vector<Batch>>;
const Tables kEmpty{{"orders", {}}, {"imports", {}}};
const Schema& SchemaOf(std::string_view table) { return table == "orders" ? kOrders : kImports; }
// Returns new tables, so that nothing has changed if this throws.
Tables Joined(Tables tables, const Tables& rows) {
  for (const auto& [name, batches] : rows) tables[name].insert(tables[name].end(), batches.begin(), batches.end());
  return tables;
}

// What all sessions see. A real shop would be a server or a lake.
struct Shop {
  std::mutex mutex;
  Tables tables = kEmpty;
  Tables Read() {
    std::lock_guard lock(mutex);
    return tables;
  }
  void Add(const Tables& rows) {
    std::lock_guard lock(mutex);
    tables = Joined(tables, rows);
  }
};

// The shop for one session. Between Begin and Commit, only this session sees what its statements write.
class ShopSession : public Catalog {
 public:
  explicit ShopSession(std::shared_ptr<Shop> shop) : shop_(std::move(shop)) {}
  void BeginWork() { work_ = Work{shop_->Read(), kEmpty}; }
  void CommitWork() { shop_->Add(std::exchange(work_, std::nullopt)->added); }
  void RollbackWork() { work_.reset(); }

  // Each statement gets an object of its own.
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    return std::make_shared<Statement>(*this, work_ ? work_->tables : shop_->Read());
  }

 private:
  struct Work {
    Tables tables;  // as they were at the start, with the rows of the statements since then
    Tables added;   // only these rows
  };

  class Writer : public TableWriter {
   public:
    explicit Writer(std::vector<Batch>& rows) : rows_(rows) {}
    void Insert(const Batch& rows) override { rows_.push_back(rows); }
    void Finish() override {}
    void Abandon() noexcept override {}

   private:
    std::vector<Batch>& rows_;
  };

  class Statement : public CatalogTransaction {
   public:
    Statement(ShopSession& session, Tables tables) : session_(session), tables_(std::move(tables)) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      const auto table = tables_.find(std::string(name.table));
      if (table == tables_.end()) return std::nullopt;
      return context.session().FromTable(Table::FromBatches(SchemaOf(name.table), table->second));
    }
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName& name, WriteKind) override {
      if (!tables_.contains(std::string(name.table))) return std::nullopt;
      auto& rows = rows_[std::string(name.table)];
      return WriteTarget{.schema = SchemaOf(name.table),
                         .open = [&rows](const WriteRequest&) { return std::make_shared<Writer>(rows); }};
    }
    // The statement has succeeded. While the session has work open, its rows only join that.
    void Commit(const CancelToken&) override {
      if (!session_.work_) return session_.shop_->Add(rows_);
      session_.work_ = Work{Joined(session_.work_->tables, rows_), Joined(session_.work_->added, rows_)};
    }
    void Rollback() noexcept override { rows_.clear(); }

   private:
    ShopSession& session_;
    const Tables tables_;
    Tables rows_;
  };

  const std::shared_ptr<Shop> shop_;
  std::optional<Work> work_;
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
  const auto shop = std::make_shared<Shop>();
  const auto importer = std::make_shared<ShopSession>(shop), visitor = std::make_shared<ShopSession>(shop);
  Session mine(runtime, 16 * 1024 * 1024), other(runtime, 16 * 1024 * 1024);
  mine.RegisterCatalog("shop", importer);
  other.RegisterCatalog("shop", visitor);
  const auto show = [&](const char* when) {
    std::cout << when << ':';
    for (const auto& [name, session] : {std::pair<const char*, const Session&>{" mine=", mine}, {" other=", other}})
      std::cout << name << Number(session.Sql("SELECT count(*) FROM shop.eu.orders").Collect()) << '/'
                << Number(session.Sql("SELECT coalesce(max(number), 0) FROM shop.eu.imports").Collect());
    std::cout << '\n';
  };
  const auto import = [&] {
    importer->BeginWork();
    mine.Execute("INSERT INTO shop.eu.orders VALUES (1, 20), (2, 35)");
    mine.Execute("INSERT INTO shop.eu.imports VALUES (42)");
  };
  import();
  show("open");
  importer->RollbackWork();
  show("rolled back");
  import();
  importer->CommitWork();
  show("committed");
}
