// SPDX-License-Identifier: MIT
#include <quixote/error.h>
#include <quixote/file.h>
#include <quixote/interchange.h>
#include <quixote/parquet.h>
#include <quixote/sql.h>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <utility>
#include <vector>

using namespace quixote;
using Bytes = std::vector<std::byte>;

// Files never change. A table is a list of them, and for each the places of the rows that are gone.
struct DataFile {
  std::shared_ptr<const Bytes> bytes;
  std::set<uint64_t> gone;
};
using Version = std::vector<DataFile>;

class ToMemory : public OutputFile {
 public:
  explicit ToMemory(Bytes& bytes) : bytes_(bytes) {}
  void Write(std::span<const std::byte> bytes, const CancelToken&) override { bytes_.insert(bytes_.end(), bytes.begin(), bytes.end()); }
  void Finish(const CancelToken&) override {}
  void Abandon() noexcept override {}

 private:
  Bytes& bytes_;
};
std::shared_ptr<const Bytes> Write(const Query& rows) {
  auto bytes = std::make_shared<Bytes>();
  WriteParquet(rows, std::make_shared<ToMemory>(*bytes));
  return bytes;
}

// The table sales.orders of a lake.
class Lake : public Catalog {
 public:
  explicit Lake(const Query& rows) { version_.push_back({Write(rows), {}}); }
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    std::lock_guard lock(mutex_);
    return std::make_shared<Transaction>(*this, version_, number_);
  }

 private:
  static inline const Schema kSchema{{{"id", Type::Int64, true, {}}, {"amount", Type::Int64, true, {}}}, {}};

  class Transaction : public CatalogTransaction {
   public:
    Transaction(Lake& lake, Version version, int number) : lake_(lake), before_(version), after_(std::move(version)), number_(number) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      if (name.schema != "sales" || name.table != "orders") return std::nullopt;
      return Rows(context.session()).Select({Col("id"), Col("amount")});
    }
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext& context, const TableName& name, WriteKind kind) override {
      if (name.schema != "sales" || name.table != "orders") return std::nullopt;
      if (kind != WriteKind::Update && kind != WriteKind::Delete)
        throw EngineError(ErrorCode::NotImplemented, "this lake only takes UPDATE and DELETE");
      const Session& session = context.session();  // Is there until the statement ends.
      return WriteTarget{.schema = kSchema,
                         .open = [this, &session](const WriteRequest&) { return std::make_shared<Writer>(*this, session); },
                         .rows = Rows(session),  // With the file and the place in it behind the columns of the table.
                         .whole_rows = true};    // A changed row goes into another file, with all of its columns.
    }
    void Commit(const CancelToken&) override {
      std::lock_guard lock(lake_.mutex_);
      if (lake_.number_ != number_) throw EngineError(ErrorCode::Invalid, "the lake has changed; run the statement again");
      lake_.version_ = std::move(after_);
      ++lake_.number_;
    }

    Version& after() { return after_; }

   private:
    Query Rows(const Session& session) const {
      std::vector<ParquetFile> files;
      for (const auto& [bytes, gone] : before_) {
        ParquetFile file{.file = MemoryFile(*bytes, bytes)};
        for (const auto row : gone) file.hidden.push_back({row, row + 1});
        files.push_back(std::move(file));
      }
      return ScanParquet(session, std::move(files), {.columns = {{.name = "id", .type = Type::Int64}, {.name = "amount", .type = Type::Int64}},
                                                     .file_number_column = "file", .row_number_column = "row"});
    }

    Lake& lake_;
    const Version before_;
    Version after_;
    const int number_;
  };

  class Writer : public TableWriter {
   public:
    Writer(Transaction& to, const Session& session) : to_(to), session_(session) {}
    void Delete(const Batch& rows) override {
      ArrowSchema schema{};
      ArrowArray array{};
      ExportArray(rows, &schema, &array);
      const auto numbers = [&](int column) {
        const auto& child = *array.children[column];
        return static_cast<const int64_t*>(child.buffers[1]) + child.offset;
      };
      const auto *files = numbers(0), *places = numbers(1);
      for (int64_t i = 0; i < array.length; ++i) to_.after()[files[i]].gone.insert(places[i]);
      array.release(&array);
      schema.release(&schema);
    }
    void Update(const Batch& rows) override {
      Delete(rows);  // It begins with the same two columns.
      changed_.push_back(rows);
    }
    void Finish() override {
      if (changed_.empty()) return;
      const auto rows = session_.FromTable(Table::FromBatches(changed_.front().schema(), changed_));
      to_.after().push_back({Write(rows.Select({Col("id"), Col("amount")})), {}});
    }
    void Abandon() noexcept override {}

   private:
    Transaction& to_;
    const Session& session_;
    std::vector<Batch> changed_;
  };

  std::mutex mutex_;
  Version version_;
  int number_ = 0;
};

int main() {
  auto runtime = Runtime::Make({2, 1, 64 * 1024 * 1024});
  Session session(runtime, 16 * 1024 * 1024);
  session.RegisterCatalog("lake", std::make_shared<Lake>(session.Sql("SELECT range AS id, range * 10 AS amount FROM range(1000)")));

  const auto changed = session.Execute("UPDATE lake.sales.orders SET amount = amount + 1 WHERE id >= 990");
  const auto deleted = session.Execute("DELETE FROM lake.sales.orders WHERE amount < 100 OR id = 995");
  std::cout << "changed=" << *changed.rows_affected << " deleted=" << *deleted.rows_affected << '\n';
  const auto left = session.Execute("SELECT 1 FROM lake.sales.orders WHERE amount % 10 = 1");
  std::cout << "left=" << left.table->num_rows() << '\n';
}
