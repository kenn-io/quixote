// SPDX-License-Identifier: MIT
// A catalog in memory for the tests of statements that write to a catalog of the application.
#pragma once
#include <algorithm>
#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

namespace quixote {
using Cells = std::vector<Cell>;
using Calls = std::vector<std::string>;

struct StoreError : std::runtime_error {
  using std::runtime_error::runtime_error;
};
struct SourceError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// What the store does wrong or Quixote does in the wrong order is counted, because destructors cannot throw.
inline std::atomic<int> broken = 0;
inline void Expect(bool holds, const char* rule) {
  if (holds) return;
  std::cerr << "broken rule: " << rule << '\n';
  ++broken;
}

struct Content {
  Schema schema;
  std::vector<size_t> with_default = {};  // -1 is the default
  std::vector<Cells> columns = {};
};

// A catalog that keeps its tables in memory. A transaction reads what was there when it began, and stages rows.
class Store : public Catalog {
 public:
  std::map<std::string, Content> tables;
  // Runs inside each call, such as "insert 2", and can throw.
  std::function<void(const std::string& call, const CancelToken& cancel)> on_call = [](const std::string&, const CancelToken&) {};
  std::function<void(const BindContext&)> on_read = [](const BindContext&) {};
  std::function<void(WriteTarget&)> change = [](WriteTarget&) {};
  std::function<Schema(Schema)> make = [](Schema schema) { return schema; };  // what becomes of the columns of a new table
  std::shared_ptr<TableWriter> instead;  // of a writer of its own
  bool whole_rows = false;               // for UPDATE
  size_t file_rows = 1000;               // UPDATE and DELETE know a row by its file and the place in it
  std::vector<Value> versions;           // that statements have asked for

  Store() {
    tables["t"] = {Schema{{{"id", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}}, {}, {{}, {}}};
    tables["log"] = {Schema{{{"n", Type::Int64, true, {}}}, {}}, {}, {{}}};
  }
  // With one "insert", "update" or "delete" for all batches in a row, because their number is no promise.
  Calls TakeCalls() {
    std::lock_guard lock(mutex_);
    Calls calls;
    int64_t rows = 0;
    for (auto& call : std::exchange(calls_, {})) {
      const auto kind = call.substr(0, 7);
      const bool batch = kind == "insert " || kind == "update " || kind == "delete ";
      if (batch && rows) calls.pop_back();
      rows = batch ? rows + std::stoll(call.substr(7)) : 0;
      calls.push_back(batch ? kind + std::to_string(rows) : std::move(call));
    }
    return calls;
  }
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext& context) override {
    Enter("begin", context.cancel());
    return std::make_shared<Transaction>(*this);
  }

 private:
  void Enter(const std::string& call, const CancelToken& cancel) {
    {
      std::lock_guard lock(mutex_);
      calls_.push_back(call);
    }
    on_call(call, cancel);
  }

  class Transaction;
  class Writer : public TableWriter {
   public:
    Writer(Transaction& to, const std::string& table, WriteRequest request) : to_(to), table_(table), request_(std::move(request)) {}
    ~Writer() override { Expect(ends_ == 1, "one of Finish() and Abandon()"); }
    void Insert(const Batch& rows) override;
    void Update(const Batch& rows) override { Change(rows, "update "); }
    void Delete(const Batch& rows) override { Change(rows, "delete "); }
    void Finish() override {
      ++ends_;
      to_.store.Enter("finish", request_.cancel);
    }
    void Abandon() noexcept override {
      ++ends_;
      to_.store.Enter("abandon", {});
    }

   private:
    void Change(const Batch& rows, const std::string& call);
    Transaction& to_;
    const std::string table_;
    const WriteRequest request_;
    int ends_ = 0;
  };
  class Transaction : public CatalogTransaction {
   public:
    explicit Transaction(Store& store) : store(store), before_(store.tables) {}
    ~Transaction() override { Expect(ends_ == staged_, "one of Commit() and Rollback() if something is staged"); }
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      store.Enter("read " + std::string(name.table), context.cancel());
      if (name.table == "view") {
        store.on_read(context);
        return context.session().Sql("SELECT 1 AS one");
      }
      const auto found = before_.find(std::string(name.table));
      if (found == before_.end()) return {};
      const auto& [schema, with_default, columns] = found->second;
      return context.session().FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)}));
    }
    std::optional<Query> ResolveTableAt(const BindContext& context, const TableName& name, const TableVersion& version) override {
      store.versions.push_back(version.value());
      return ResolveTable(context, name);
    }
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext& context, const TableName& name, WriteKind kind) override {
      CHECK(kind == WriteKind::Insert || kind == WriteKind::Update || kind == WriteKind::Delete);
      const std::string table(name.table);
      store.Enter("target " + std::string(name.schema) + "." + table +
                      (kind == WriteKind::Update ? " update" : kind == WriteKind::Delete ? " delete" : ""), context.cancel());
      const auto* found = Find(table);
      if (!found) return {};
      WriteTarget target{found->schema, found->with_default, [this, table](const WriteRequest& request) {
        std::string call = "open";
        for (const auto column : request.columns) call += " " + std::to_string(column);
        store.Enter(call, request.cancel);
        if (store.instead) return store.instead;
        return std::shared_ptr<TableWriter>(std::make_shared<Writer>(*this, table, request));
      }};
      if (kind == WriteKind::Update || kind == WriteKind::Delete) {
        target.rows = WithPlaces(context.session(), *found);
        target.whole_rows = store.whole_rows;
      }
      store.change(target);
      staged_ = 1;
      return target;
    }
    bool CreateTable(const BindContext& context, const TableName& name, const CreateTableRequest& request) override {
      std::string call = "create " + std::string(name.schema) + "." + std::string(name.table);
      for (const auto& f : request.schema.fields) call += " " + f.name + ":" + f.type.ToString() + (f.nullable ? "" : "!");
      store.Enter(call + (request.or_replace ? " or replace" : ""), context.cancel());
      const std::string table(name.table);
      if (Find(table) && !request.or_replace) return false;
      Content content{store.make(request.schema)};
      content.columns.resize(content.schema.fields.size());
      created_[table] = std::move(content);
      dropped_.insert(table);
      staged_ = 1;
      return true;
    }
    bool DropTable(const BindContext& context, const TableName& name) override {
      store.Enter("drop " + std::string(name.schema) + "." + std::string(name.table), context.cancel());
      const std::string table(name.table);
      if (!Find(table)) return false;
      created_.erase(table);
      dropped_.insert(table);
      staged_ = 1;
      return true;
    }
    // The table with what is staged.
    const Content* Find(const std::string& table) const {
      if (const auto found = created_.find(table); found != created_.end()) return &found->second;
      const auto found = before_.find(table);
      return found == before_.end() || dropped_.contains(table) ? nullptr : &found->second;
    }
    void Commit(const CancelToken& cancel) override {
      ++ends_;
      store.Enter("commit", cancel);
      auto tables = store.tables;
      for (const auto& table : dropped_) tables.erase(table);
      for (const auto& [table, content] : created_) tables[table] = content;
      for (const auto& [name, rows] : changed) {
        auto& columns = tables[name].columns;
        for (const auto& [row, values] : rows)
          for (const auto& [column, value] : values) columns[column][row] = value;
        for (auto& column : columns) {
          Cells left;
          for (size_t row = 0; row < column.size(); ++row)
            if (const auto change = rows.find(row); change == rows.end() || !change->second.empty()) left.push_back(column[row]);
          column = std::move(left);
        }
      }
      for (auto& [name, columns] : staged)
        for (size_t c = 0; c < columns.size(); ++c) std::ranges::copy(columns[c], std::back_inserter(tables[name].columns[c]));
      store.tables.swap(tables);
    }
    void Rollback() noexcept override {
      ++ends_;
      staged.clear();
      changed.clear();
      store.Enter("rollback", {});
    }
    Store& store;
    std::map<std::string, std::vector<Cells>> staged;
    // The new values of a row by its number, or none if it goes away.
    std::map<std::string, std::map<size_t, std::map<size_t, Cell>>> changed;

   private:
    // In several batches, for several threads.
    Query WithPlaces(const Session& session, const Content& content) const {
      auto [schema, with_default, columns] = content;
      schema.fields.push_back({"file", Type::Int64, false, {}});
      schema.fields.push_back({"place", Type::Int64, false, {}});
      std::vector<Batch> batches;
      for (size_t from = 0; from < columns[0].size(); from += store.file_rows) {
        const auto count = std::min(store.file_rows, columns[0].size() - from);
        std::vector<Cells> cells;
        for (const auto& column : columns) cells.emplace_back(column.begin() + from, column.begin() + from + count);
        cells.emplace_back(count, Cell(from / store.file_rows));
        for (cells.emplace_back(); cells.back().size() < count;) cells.back().push_back(cells.back().size());
        batches.push_back(FixtureBatch(schema, cells));
      }
      return session.FromTable(Table::FromBatches(schema, batches));
    }
    const std::map<std::string, Content> before_;
    std::map<std::string, Content> created_;
    std::set<std::string> dropped_;
    int staged_ = 0, ends_ = 0;
  };

  std::mutex mutex_;
  Calls calls_;
};

inline void Store::Writer::Insert(const Batch& rows) {
  Expect(ends_ == 0, "no Insert() after the end");
  Expect(rows.num_rows() > 0 && rows.schema().fields.size() == request_.columns.size(), "rows with the columns of the request");
  to_.store.Enter("insert " + std::to_string(rows.num_rows()), request_.cancel);
  const auto& table = *to_.Find(table_);
  auto& staged = to_.staged[table_];
  staged.resize(table.schema.fields.size());
  const auto given = Table::FromBatches(rows.schema(), {rows});
  for (size_t c = 0; c < staged.size(); ++c) {
    const auto at = std::ranges::find(request_.columns, c) - request_.columns.begin();
    Cells cells(rows.num_rows(), std::ranges::find(table.with_default, c) == table.with_default.end() ? Cell{} : Cell{-1});
    if (at < static_cast<ptrdiff_t>(request_.columns.size())) {
      CHECK(rows.schema().fields[at] == table.schema.fields[c]);
      cells = Values(given, at);
    }
    std::ranges::copy(cells, std::back_inserter(staged[c]));
  }
}

inline void Store::Writer::Change(const Batch& rows, const std::string& call) {
  Expect(ends_ == 0, "no change after the end");
  const auto& fields = rows.schema().fields;
  const bool whole = to_.store.whole_rows && call == "update ";
  auto columns = request_.columns;
  if (whole) {
    columns.resize(to_.Find(table_)->schema.fields.size());
    std::iota(columns.begin(), columns.end(), size_t{0});
  }
  Expect(rows.num_rows() > 0 && fields.size() == 2 + columns.size(), "rows with their place and the columns of the request, or all");
  CHECK(fields[0].name == "file" && fields[1].name == "place");
  to_.store.Enter(call + std::to_string(rows.num_rows()), request_.cancel);
  const auto& table = *to_.Find(table_);
  const auto given = Table::FromBatches(rows.schema(), {rows});
  const auto files = Values(given, 0), places = Values(given, 1);
  std::vector<Cells> values;
  for (size_t v = 0; v < columns.size(); ++v) {
    CHECK(fields[2 + v] == table.schema.fields[columns[v]]);
    values.push_back(Values(given, 2 + v));
  }
  for (size_t i = 0; i < files.size(); ++i) {
    std::map<size_t, Cell> row;
    for (size_t v = 0; v < values.size(); ++v) row[columns[v]] = values[v][i];
    Expect(to_.changed[table_].emplace(*files[i] * to_.store.file_rows + *places[i], std::move(row)).second, "each row once");
  }
}

// Hands out what `next` returns, which gets the number of the call.
class Feed : public BatchSource {
 public:
  Feed(Schema schema, std::function<std::optional<Batch>(int)> next, std::function<void()> on_cancel)
      : schema_(std::move(schema)), next_(std::move(next)), on_cancel_(std::move(on_cancel)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override { return next_(calls_++); }
  void RequestCancel() noexcept override { on_cancel_(); }

 private:
  const Schema schema_;
  const std::function<std::optional<Batch>(int)> next_;
  const std::function<void()> on_cancel_;
  int calls_ = 0;
};

struct Fixture {
  std::shared_ptr<Runtime> runtime;
  Session session;
  std::shared_ptr<Store> store = std::make_shared<Store>();
  explicit Fixture(uint64_t memory = 64 << 20) : runtime(MakeTestRuntime({2, 2, memory})), session(runtime, memory / 4) {
    session.RegisterCatalog("store", store);
  }
  int64_t Run(const std::string& sql) { return session.Execute(sql).rows_affected.value(); }
  const Cells& Column(size_t column, const std::string& table = "t") { return store->tables.at(table).columns.at(column); }
  bool Empty() { return Column(0).empty(); }
  // The table `feed` with the column `x`.
  void AddFeed(std::function<std::optional<Batch>(int)> next, std::function<void()> on_cancel = [] {}) {
    session.RegisterQuery("feed", session.FromSource(kFeed, [=](const ScanRequest&) { return std::make_shared<Feed>(kFeed, next, on_cancel); }));
  }
  static Batch Rows(Cells x) { return FixtureBatch(kFeed, {std::move(x)}); }
  static inline const Schema kFeed{{{"x", Type::Int64, true, {}}}, {}};
};

template <class Error = EngineError, class F>
std::string Fails(F run, std::optional<ErrorCode> code = {}) {
  try { run(); }
  catch (const Error& error) {
    if constexpr (std::is_same_v<Error, EngineError>) CHECK(!code || error.code() == *code);
    return error.what();
  }
  throw std::runtime_error("expected an error");
}
inline bool Has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

// Waits inside a call until the token is cancelled.
inline void WaitFor(const CancelToken& cancel) {
  std::promise<void> told;
  const auto callback = cancel.OnCancel([&] { told.set_value(); });
  told.get_future().wait();
  CHECK(cancel.cancelled());
}
}  // namespace quixote
