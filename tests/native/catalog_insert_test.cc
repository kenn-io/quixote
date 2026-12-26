// SPDX-License-Identifier: MIT
// INSERT into a table of a catalog that the host has registered.
#include <algorithm>
#include <atomic>
#include <functional>
#include <future>
#include <iostream>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "failing_new.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/ast.h"

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Calls = std::vector<std::string>;

struct StoreError : std::runtime_error {
  using std::runtime_error::runtime_error;
};
struct SourceError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// What the store does wrong or Quixote does in the wrong order is counted, because destructors cannot throw.
std::atomic<int> broken = 0;
void Expect(bool holds, const char* rule) {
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
  std::shared_ptr<TableWriter> instead;  // of a writer of its own

  Store() {
    tables["t"] = {Schema{{{"id", Type::Int64, false, {}}, {"v", Type::Int64, true, {}}}, {}}, {}, {{}, {}}};
    tables["log"] = {Schema{{{"n", Type::Int64, true, {}}}, {}}, {}, {{}}};
  }
  // With one "insert" for all batches in a row, because their number is no promise.
  Calls TakeCalls() {
    std::lock_guard lock(mutex_);
    Calls calls;
    int64_t rows = 0;
    for (auto& call : std::exchange(calls_, {})) {
      const bool insert = call.starts_with("insert ");
      if (insert && rows) calls.pop_back();
      rows = insert ? rows + std::stoll(call.substr(7)) : 0;
      calls.push_back(insert ? "insert " + std::to_string(rows) : std::move(call));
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
    void Finish() override {
      ++ends_;
      to_.store.Enter("finish", request_.cancel);
    }
    void Abandon() noexcept override {
      ++ends_;
      to_.store.Enter("abandon", {});
    }

   private:
    Transaction& to_;
    const std::string table_;
    const WriteRequest request_;
    int ends_ = 0;
  };
  class Transaction : public CatalogTransaction {
   public:
    explicit Transaction(Store& store) : store(store), before_(store.tables) {}
    ~Transaction() override { Expect(ends_ == targets_, "one of Commit() and Rollback() for each target"); }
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
    std::optional<WriteTarget> ResolveWriteTarget(const BindContext& context, const TableName& name, WriteKind kind) override {
      CHECK(kind == WriteKind::Insert);
      const std::string table(name.table);
      store.Enter("target " + std::string(name.schema) + "." + table, context.cancel());
      const auto found = before_.find(table);
      if (found == before_.end()) return {};
      WriteTarget target{found->second.schema, found->second.with_default, [this, table](const WriteRequest& request) {
        std::string call = "open";
        for (const auto column : request.columns) call += " " + std::to_string(column);
        store.Enter(call, request.cancel);
        if (store.instead) return store.instead;
        return std::shared_ptr<TableWriter>(std::make_shared<Writer>(*this, table, request));
      }};
      store.change(target);
      ++targets_;
      return target;
    }
    void Commit(const CancelToken& cancel) override {
      ++ends_;
      store.Enter("commit", cancel);
      auto tables = store.tables;
      for (auto& [name, columns] : staged)
        for (size_t c = 0; c < columns.size(); ++c) std::ranges::copy(columns[c], std::back_inserter(tables[name].columns[c]));
      store.tables.swap(tables);
    }
    void Rollback() noexcept override {
      ++ends_;
      staged.clear();
      store.Enter("rollback", {});
    }
    Store& store;
    std::map<std::string, std::vector<Cells>> staged;

   private:
    const std::map<std::string, Content> before_;
    int targets_ = 0, ends_ = 0;
  };

  std::mutex mutex_;
  Calls calls_;
};

void Store::Writer::Insert(const Batch& rows) {
  Expect(ends_ == 0, "no Insert() after the end");
  Expect(rows.num_rows() > 0 && rows.schema().fields.size() == request_.columns.size(), "rows with the columns of the request");
  to_.store.Enter("insert " + std::to_string(rows.num_rows()), request_.cancel);
  const auto& table = to_.store.tables.at(table_);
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
  int64_t Run(const std::string& sql) { return session.Execute(sql).rows_affected; }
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
bool Has(const std::string& text, const std::string& part) { return text.find(part) != std::string::npos; }

// Waits inside a call until the token is cancelled.
void WaitFor(const CancelToken& cancel) {
  std::promise<void> told;
  const auto callback = cancel.OnCancel([&] { told.set_value(); });
  told.get_future().wait();
  CHECK(cancel.cancelled());
}

void RowsArrive() {
  Fixture f;
  CHECK(f.Run("INSERT INTO store.s.t VALUES (1, 10), (2, NULL)") == 2);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 2", "finish", "commit"}));
  CHECK(f.Column(0) == (Cells{1, 2}) && f.Column(1) == (Cells{10, {}}));
  // Rows from a query, in its order, with the types of the table.
  f.session.Execute("CREATE TABLE mine AS SELECT CAST(i AS INTEGER) AS i, CAST(i * 2 AS VARCHAR) AS s FROM generate_series(1, 50000) AS g(i)");
  CHECK(f.Run("INSERT INTO STORE.s.t SELECT i, s FROM mine WHERE i % 2 = 0 ORDER BY i DESC") == 25000);
  CHECK(f.Column(0).size() == 25002);
  for (int64_t i = 0; i < 25000; ++i) CHECK(f.Column(0)[2 + i] == 50000 - 2 * i && f.Column(1)[2 + i] == 100000 - 4 * i);
  // Nothing is a result too.
  f.store->TakeCalls();
  CHECK(f.Run("INSERT INTO store.s.t SELECT 1, 1 WHERE false") == 0);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "finish", "commit"}));
}

void OnlyNamedColumns() {
  Fixture f;
  // In the order of the table, whatever the statement says.
  CHECK(f.Run("INSERT INTO store.s.t (V, id) VALUES (10, 1)") == 1);
  CHECK(f.Run("INSERT INTO store.s.t (id) SELECT 2") == 1);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 1", "finish", "commit",
                                       "begin", "target s.t", "open 0", "insert 1", "finish", "commit"}));
  CHECK(f.Column(0) == (Cells{1, 2}) && f.Column(1) == (Cells{10, {}}));
  // One that can hold no null has to be named.
  const auto missing = Fails([&] { f.Run("INSERT INTO store.s.t (v) VALUES (5)"); }, ErrorCode::Invalid);
  CHECK(Has(missing, "INSERT into store.s.t") && Has(missing, "id"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  // Unless the host fills it. It can also list one that can hold nulls.
  f.store->tables["t"].with_default = {1, 0};
  CHECK(f.Run("INSERT INTO store.s.t (v) VALUES (5)") == 1);
  CHECK(f.Run("INSERT INTO store.s.t (id) VALUES (6)") == 1);
  CHECK(f.Column(0) == (Cells{1, 2, -1, 6}) && f.Column(1) == (Cells{10, {}, 5, -1}));
  for (const auto& [sql, message] : std::map<std::string, std::string>{
           {"INSERT INTO store.s.t (id, w) VALUES (1, 2)", "unknown column in INSERT: w"},
           {"INSERT INTO store.s.t (id, ID) VALUES (1, 2)", "column listed twice in INSERT: ID"},
           {"INSERT INTO store.s.t (id) VALUES (1, 2)", "1 target columns"},
           {"INSERT INTO store.s.t VALUES (1)", "2 target columns"}}) {
    f.store->TakeCalls();
    CHECK(Has(Fails([&] { f.Run(sql); }), message));
    CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  }
  // A number that is no column shows at the first statement.
  f.store->tables["t"].with_default = {2};
  CHECK(Has(Fails([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }, ErrorCode::Invalid), "columns_with_default"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
}

void Names() {
  Fixture f;
  f.session.Execute("CREATE TABLE t AS SELECT 1 AS id, 2 AS v; CREATE TABLE only_mine AS SELECT 1 AS id");
  CHECK(Has(Fails([&] { f.Run("INSERT INTO Store.S.only_mine VALUES (1)"); }), "table does not exist: Store.S.only_mine"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target S.only_mine"}));
  CHECK(Has(Fails([&] { f.Run("INSERT INTO nowhere.s.t VALUES (1, 2)"); }), "unknown catalog: nowhere"));
  CHECK(Has(Fails([&] { f.Run("INSERT INTO store.t VALUES (1, 2)"); }), "unknown schema: store"));
  // A function, a catalog without BeginStatement(), and one whose transactions only read. Those have nothing to roll back.
  static int ends = 0;
  class ReadOnly : public Catalog {
    class Transaction : public CatalogTransaction {
      std::optional<Query> ResolveTable(const BindContext& context, const TableName&) override { return context.session().Sql("SELECT 1 AS id, 2 AS v"); }
      void Commit(const CancelToken&) override { ++ends; }
      void Rollback() noexcept override { ++ends; }
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(); }
  };
  f.session.RegisterCatalog("function", [](const BindContext& context, const TableName&) {
    return std::optional(context.session().Sql("SELECT 1 AS id, 2 AS v"));
  });
  f.session.RegisterCatalog("plain", std::make_shared<Catalog>());
  f.session.RegisterCatalog("reader", std::make_shared<ReadOnly>());
  for (const std::string catalog : {"function", "plain"})
    CHECK(Has(Fails([&] { f.Run("INSERT INTO " + catalog + ".s.t VALUES (1, 2)"); }, ErrorCode::Invalid),
              "cannot INSERT into " + catalog + ".s.t: its catalog is read-only"));
  CHECK(Has(Fails([&] { f.Run("INSERT INTO reader.s.t VALUES (1, 2)"); }, ErrorCode::NotImplemented),
            "cannot INSERT into reader.s.t: its catalog does not support this"));
  CHECK(ends == 0);
  CHECK(f.session.Execute("SELECT * FROM t").table->num_rows() == 1 && f.Empty());
  // After a table or an expression, this could also be an alias.
  for (const std::string rows : {"VALUES (1, 2)", "SELECT id, v FROM t", "SELECT 1, 2", "SELECT id, v FROM t WHERE v > 1"})
    for (const std::string returned : {"id", "*", "id, v"})
      CHECK(Has(Fails([&] { f.Run("INSERT INTO store.s.t " + rows + " RETURNING " + returned); }, ErrorCode::NotImplemented),
                "INSERT does not support RETURNING"));
  CHECK(f.Run("INSERT INTO store.s.t SELECT returning.id, 3 FROM t returning; INSERT INTO t SELECT 1, 2 AS returning") == 1);
}

void AFailureLeavesNothing() {
  Fixture f;
  f.session.Execute("CREATE TABLE many AS SELECT i AS a, i AS b FROM generate_series(1, 100000) AS g(i)");
  const std::string sql = "INSERT INTO store.s.t SELECT a, b FROM many";
  // The second batch, after the first one was taken.
  int inserts = 0;
  f.store->on_call = [&](const std::string& call, const CancelToken&) {
    if (call.starts_with("insert") && ++inserts == 2) throw StoreError("full");
  };
  CHECK(Fails<StoreError>([&] { f.Run(sql); }) == "full");
  auto calls = f.store->TakeCalls();
  CHECK(inserts == 2 && calls.size() == 6 && calls[4] == "abandon" && calls[5] == "rollback");
  CHECK(f.Empty());
  // The same statement goes through afterwards.
  f.store->on_call = [](const std::string&, const CancelToken&) {};
  CHECK(f.Run(sql) == 100000 && f.Column(0).size() == 100000);
  f.store->tables = Store().tables;
  f.store->TakeCalls();

  // Each call can fail, and its exception arrives as it is, also one of Quixote's own class.
  const std::string one = "INSERT INTO store.s.t VALUES (1, 2)";
  const std::vector<std::pair<std::string, Calls>> after{
      {"begin", {"begin"}},
      {"target s.t", {"begin", "target s.t"}},
      {"open 0 1", {"begin", "target s.t", "open 0 1", "rollback"}},
      {"insert 1", {"begin", "target s.t", "open 0 1", "insert 1", "abandon", "rollback"}},
      {"finish", {"begin", "target s.t", "open 0 1", "insert 1", "finish", "rollback"}},
      {"commit", {"begin", "target s.t", "open 0 1", "insert 1", "finish", "commit"}}};
  for (const auto& [failing, expected] : after) {
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == failing) throw StoreError(failing); };
    CHECK(Fails<StoreError>([&] { f.Run(one); }) == failing);
    CHECK(f.store->TakeCalls() == expected && f.Empty());
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call == failing) throw EngineError(ErrorCode::IO, failing); };
    CHECK(Fails([&] { f.Run(one); }, ErrorCode::IO) == failing);
    CHECK(f.store->TakeCalls() == expected && f.Empty());
  }

  // A value that does not fit, late. The error names the table.
  f.store->on_call = [](const std::string&, const CancelToken&) {};
  for (const std::string late : {"CASE WHEN a = 90000 THEN 'x' ELSE '1' END", "CASE WHEN a < 90000 THEN a END"}) {
    const auto message = Fails([&] { f.Run("INSERT INTO store.s.t SELECT " + late + ", b FROM many"); });
    CHECK(message.starts_with("INSERT into store.s.t: "));
    calls = f.store->TakeCalls();
    CHECK(calls[2] == "open 0 1" && calls[calls.size() - 2] == "abandon" && calls.back() == "rollback" && f.Empty());
  }
  // A plan that fails.
  Fails([&] { f.Run("INSERT INTO store.s.t SELECT nothing, 1 FROM many"); });
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
}

void ATargetThatIsIncomplete() {
  Fixture f;
  const std::string one = "INSERT INTO store.s.t VALUES (1, 2)";
  f.store->change = [](WriteTarget& target) { target.open = [](const WriteRequest&) { return nullptr; }; };
  CHECK(Has(Fails([&] { f.Run(one); }, ErrorCode::Invalid), "store.s.t"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  f.store->change = [](WriteTarget& target) { target.open = nullptr; };
  CHECK(Has(Fails([&] { f.Run(one); }, ErrorCode::Invalid), "without a function to open it for store.s.t"));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  // One that cannot commit says so and does not lose the rows in silence.
  class Forgetful : public Catalog {
    class Writer : public TableWriter {
      void Insert(const Batch&) override {}
      void Finish() override {}
      void Abandon() noexcept override {}
    };
    class Transaction : public CatalogTransaction {
      std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return {}; }
      std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName&, WriteKind) override {
        return WriteTarget{.schema = {{{"a", Type::Int64, true, {}}}, {}}, .open = [](const WriteRequest&) { return std::make_shared<Writer>(); }};
      }
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(); }
  };
  f.session.RegisterCatalog("forgetful", std::make_shared<Forgetful>());
  CHECK(Has(Fails([&] { f.Run("INSERT INTO forgetful.s.t VALUES (1)"); }, ErrorCode::NotImplemented), "Commit"));
}

void TheFirstErrorCounts() {
  // The source fails while the host waits, which then has something of its own to say.
  {
    Fixture f;
    std::latch inside(1);
    f.AddFeed([&](int call) -> std::optional<Batch> {
      if (call == 0) return Fixture::Rows({1, 2});
      inside.wait();
      throw SourceError("the source is gone");
    });
    f.store->on_call = [&](const std::string& call, const CancelToken& cancel) {
      if (!call.starts_with("insert")) return;
      inside.count_down();
      WaitFor(cancel);
      throw StoreError("disturbed");
    };
    CHECK(Fails<SourceError>([&] { f.Run("INSERT INTO store.s.t SELECT x, x FROM feed"); }) == "the source is gone");
    CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 2", "abandon", "rollback"}));
  }
  // The host fails first, and the source only when it is told to stop.
  {
    Fixture f;
    std::latch stop(1);
    f.AddFeed([&](int call) -> std::optional<Batch> {
      if (call == 0) return Fixture::Rows({1, 2});
      stop.wait();
      throw SourceError("interrupted");
    }, [&] { stop.count_down(); });
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call.starts_with("insert")) throw StoreError("full"); };
    CHECK(Fails<StoreError>([&] { f.Run("INSERT INTO store.s.t SELECT x, x FROM feed"); }) == "full");
    CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 2", "abandon", "rollback"}));
  }
  // The LIMIT has all its rows, and the host has taken them, when the source fails behind it. No row gets to the LIMIT
  // before the source is asked for more, because then nobody might ask it again, and nothing would fail.
  {
    Fixture f;
    std::latch asked(1), stop(1), taken(1);
    struct Wait : FunctionEvaluator {
      explicit Wait(std::latch& latch) : latch(latch) {}
      Batch Evaluate(const Batch& arguments) override {
        latch.wait();
        return arguments;
      }
      void RequestCancel() noexcept override {}
      std::latch& latch;
    };
    f.session.RegisterFunction("acme_wait", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Wait>(asked); }});
    f.AddFeed([&](int call) -> std::optional<Batch> {
      if (call == 0) return Fixture::Rows({1, 2});
      asked.count_down();
      stop.wait();
      taken.wait();
      throw SourceError("behind the limit");
    }, [&] { stop.count_down(); });
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call.starts_with("insert")) taken.count_down(); };
    CHECK(Fails<SourceError>([&] { f.Run("INSERT INTO store.s.t SELECT acme_wait(x), x FROM feed LIMIT 1"); }) == "behind the limit");
    CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 1", "abandon", "rollback"}));
  }
  // Somebody cancels while the host cleans up after its own error.
  for (const std::string where : {"open 0 1", "insert 1", "finish"}) {
    Fixture f;
    f.store->on_call = [&](const std::string& call, const CancelToken&) {
      if (call == where) throw StoreError("full");
      if (call == "rollback") f.session.Cancel();
    };
    CHECK(Fails<StoreError>([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }) == "full");
  }
  // The query has already ended without an error when the host refuses the last batch.
  {
    Fixture f;
    f.store->on_call = [&](const std::string& call, const CancelToken&) {
      if (!call.starts_with("insert")) return;
      while (f.runtime->stats().active_reserved_bytes) std::this_thread::yield();
      throw StoreError("not that one");
    };
    CHECK(Fails<StoreError>([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }) == "not that one");
    CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 1", "abandon", "rollback"}));
    CHECK(f.Empty());
  }
}

void ACancelInEachCall() {
  const std::vector<std::pair<std::string, Calls>> after{
      {"begin", {"begin"}},
      {"target s.t", {"begin", "target s.t", "rollback"}},
      {"open 0 1", {"begin", "target s.t", "open 0 1", "abandon", "rollback"}},
      {"insert 1", {"begin", "target s.t", "open 0 1", "insert 1", "abandon", "rollback"}},
      {"finish", {"begin", "target s.t", "open 0 1", "insert 1", "finish", "rollback"}}};
  for (const bool close : {false, true}) {
    for (const auto& [where, expected] : after) {
      for (const bool throws : {false, true}) {
        Fixture f;
        // Another thread cancels while the host waits.
        std::latch inside(1);
        std::jthread other([&] {
          inside.wait();
          close ? f.session.Close() : f.session.Cancel();
        });
        f.store->on_call = [&](const std::string& call, const CancelToken& cancel) {
          if (call != where) return;
          inside.count_down();
          WaitFor(cancel);
          if (throws) throw StoreError("interrupted");
        };
        Fails([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }, ErrorCode::Cancelled);
        auto calls = expected;
        if (throws && where == "target s.t") calls.pop_back();  // It has given no target.
        if (throws && where == "open 0 1") calls.erase(calls.end() - 2);  // And here no writer.
        CHECK(f.store->TakeCalls() == calls && f.Empty());
      }
    }
  }
}

void ACommitDecides() {
  for (const bool close : {false, true}) {
    Fixture f;
    const auto cancel = [&] { close ? f.session.Close() : f.session.Cancel(); };
    f.store->on_call = [&](const std::string& call, const CancelToken& token) {
      if (call != "commit") return;
      cancel();
      CHECK(token.cancelled());
    };
    CHECK(f.Run("INSERT INTO store.s.t VALUES (1, 2)") == 1);
    CHECK(f.Column(0) == Cells{1});
  }
  Fixture f;
  f.store->on_call = [&](const std::string& call, const CancelToken&) {
    if (call != "commit") return;
    f.session.Cancel();
    throw StoreError("the server did not answer");
  };
  CHECK(Fails<StoreError>([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }) == "the server did not answer");
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "open 0 1", "insert 1", "finish", "commit"}));
}

void ItReadsWhatWasThere() {
  Fixture f;
  f.Run("INSERT INTO store.s.t VALUES (1, 2), (3, 4)");
  f.store->TakeCalls();
  CHECK(f.Run("INSERT INTO store.s.t SELECT a.id + 10, b.v FROM store.s.t a JOIN store.s.t b ON a.id = b.id ORDER BY 1") == 2);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "read t", "open 0 1", "insert 2", "finish", "commit"}));
  CHECK(f.Column(0) == (Cells{1, 3, 11, 13}));
  // One catalog with two names is one, with one moment.
  f.session.RegisterCatalog("again", f.store);
  CHECK(f.Run("INSERT INTO again.s.t SELECT id + 100, v FROM store.s.t WHERE id < 3") == 1);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "read t", "open 0 1", "insert 1", "finish", "commit"}));
  // From one catalog into another one, and into a table of the session.
  auto other = std::make_shared<Store>();
  f.session.RegisterCatalog("other", other);
  CHECK(f.Run("INSERT INTO other.s.t SELECT * FROM store.s.t") == 5);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "read t"}));
  CHECK(other->tables.at("t").columns[0].size() == 5 && f.Column(0).size() == 5);
  f.session.Execute("CREATE TABLE mine (id BIGINT, v BIGINT); INSERT INTO mine SELECT * FROM store.s.t");
  CHECK(f.store->TakeCalls() == (Calls{"begin", "read t"}));
}

void EachRunIsAStatement() {
  Fixture f;
  const Calls once{"begin", "target s.t", "open 0 1", "insert 1", "finish", "commit"};
  Calls twice = once;
  twice.insert(twice.end(), once.begin(), once.end());
  f.session.Execute("INSERT INTO store.s.t VALUES (1, 2); INSERT INTO store.s.t VALUES (3, 4)");
  CHECK(f.store->TakeCalls() == twice);
  // The types of parameters take several plans, which ask once.
  const auto statement = sql::ParseStatement("INSERT INTO store.s.t SELECT ?, x + ? FROM (SELECT 1 AS x)");
  const auto types = sql::InferParameterTypes(f.session, statement);
  CHECK(types.size() == 2 && types[0] == Type(Type::Int64));
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  std::vector<sql::BoundParam> values(2);
  for (auto& value : values) value = {.type = Type::Int64, .is_null = false, .int_val = 7};
  sql::ValidateStatement(f.session, statement, values);
  CHECK(f.store->TakeCalls() == (Calls{"begin", "target s.t", "rollback"}));
  for (int run = 0; run < 2; ++run) CHECK(sql::ExecuteStatement(f.session, statement, {}, {}, values).rows_affected == 1);
  CHECK(f.store->TakeCalls() == twice);
  CHECK(f.Column(0) == (Cells{1, 3, 7, 7}) && f.Column(1) == (Cells{2, 4, 8, 8}));
}

// An application that keeps a transaction open over several statements (#622). While it does, the objects that its
// catalog gives to the statements of its session work on a copy of the tables that nobody else sees.
class KeepsOpen : public Catalog {
 public:
  explicit KeepsOpen(std::shared_ptr<Store> all) : all_(std::move(all)) {}
  void Open() {
    open_ = std::make_shared<Store>();
    open_->tables = all_->tables;
  }
  void Publish() { all_->tables = std::exchange(open_, nullptr)->tables; }
  void Drop() { open_ = nullptr; }
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext& context) override { return (open_ ? open_ : all_)->BeginStatement(context); }

 private:
  const std::shared_ptr<Store> all_;
  std::shared_ptr<Store> open_;
};

// New orders and the number of the last import become visible together, or not at all.
void AnApplicationKeepsATransactionOpen() {
  Fixture f;
  const auto mine = std::make_shared<KeepsOpen>(f.store);
  Session session(f.runtime, 16 << 20);
  session.RegisterCatalog("store", mine);
  session.Execute("CREATE TABLE incoming AS SELECT * FROM (VALUES (1, 10), (2, 20)) AS r(id, v)");
  // The orders and the last import.
  const auto sees = [](Session& reader) {
    const auto rows = reader.Sql("SELECT count(*) AS orders, (SELECT max(n) FROM store.s.log) AS import FROM store.s.t").Collect();
    return Cells{Values(rows, 0).at(0), Values(rows, 1).at(0)};
  };
  const auto import = [&] {
    CHECK(session.Execute("INSERT INTO store.s.t SELECT * FROM incoming").rows_affected == 2);
    CHECK(session.Execute("INSERT INTO store.s.log VALUES (42)").rows_affected == 1);
  };
  const Cells nothing{0, {}}, imported{2, 42};

  mine->Open();
  import();
  CHECK(sees(session) == imported && sees(f.session) == nothing);
  // The next statement writes from what is staged. One that fails takes only its own rows with it.
  CHECK(session.Execute("INSERT INTO store.s.t SELECT id + 10, v FROM store.s.t").rows_affected == 2);
  Fails([&] { session.Execute("INSERT INTO store.s.t VALUES (5, 50), (NULL, 60)"); });
  CHECK(sees(session) == (Cells{4, 42}) && sees(f.session) == nothing);
  mine->Drop();
  CHECK(sees(session) == nothing && sees(f.session) == nothing);

  mine->Open();
  import();
  // A plan reads what it found when it was made.
  const auto before = f.session.Sql("SELECT count(*) FROM store.s.t");
  mine->Publish();
  CHECK(sees(session) == imported && sees(f.session) == imported);
  CHECK(Values(before.Collect(), 0) == Cells{0});
  // Without an open transaction, each statement is one of its own again.
  session.Execute("INSERT INTO store.s.log VALUES (43)");
  CHECK(sees(f.session) == (Cells{2, 43}));
}

void StatementsInsideOfCalls() {
  Fixture f;
  const Calls log{"begin", "target s.log", "open 0", "insert 1", "finish", "commit"};
  const auto with_log = [&](const Calls& before, const Calls& after) {
    Calls all = before;
    all.insert(all.end(), log.begin(), log.end());
    all.insert(all.end(), after.begin(), after.end());
    return all;
  };
  // One that writes while another one is planned has a transaction of its own, so it commits nothing but its rows.
  f.store->on_read = [&](const BindContext&) { f.session.Execute("INSERT INTO store.s.log VALUES (1)"); };
  CHECK(f.session.Execute("SELECT v.one, t.id FROM store.s.view AS v, store.s.t AS t").table->num_rows() == 0);
  CHECK(f.store->TakeCalls() == with_log({"begin", "read view"}, {"read t"}));
  CHECK(f.Column(0, "log") == Cells{1});
  // So has one in any call around the query.
  for (const std::string where : {"open 0 1", "finish", "commit"}) {
    f.store->on_call = [&, inside = false](const std::string& call, const CancelToken&) mutable {
      if (call == where && !std::exchange(inside, true)) f.session.Execute("INSERT INTO store.s.log SELECT count(*) FROM store.s.log");
    };
    CHECK(f.Run("INSERT INTO store.s.t VALUES (1, 2)") == 1);
    Calls before, after;
    for (const std::string call : {"begin", "target s.t", "open 0 1", "insert 1", "finish", "commit"})
      (after.empty() && std::ranges::find(before, where) == before.end() ? before : after).push_back(call);
    auto expected = with_log(before, after);
    expected.insert(expected.begin() + before.size() + 2, "read log");
    CHECK(f.store->TakeCalls() == expected);
  }
  CHECK(f.Column(0, "log") == (Cells{1, 1, 2, 3}) && f.Column(0).size() == 3);
}

// An INSERT that a lookup runs has a time of its own too, as it has a moment of its own for its tables.
void AnInsertInALookupHasItsOwnTime() {
  Fixture f;
  const std::string now = "date_diff('microsecond', TIMESTAMP '2020-01-01', now()::TIMESTAMP)";
  f.store->on_read = [&](const BindContext&) {
    const auto before = std::chrono::system_clock::now();
    while (std::chrono::system_clock::now() - before < std::chrono::microseconds(2)) std::this_thread::yield();
    f.session.Execute("INSERT INTO store.s.log SELECT " + now);
  };
  const auto around = Values(*f.session.Execute("SELECT " + now + " FROM store.s.view").table, 0).at(0);
  CHECK(f.Column(0, "log").size() == 1 && f.Column(0, "log").at(0) > around);
}

// What a call of the writer or the transaction reads is not from the moment of a lookup around the INSERT, which is older.
// It does not matter which session runs the INSERT.
void CallsReadTheirOwnMoment() {
  for (const bool same_session : {true, false}) {
    for (const std::string where : {"open 0", "finish", "commit", "abandon", "rollback"}) {
      Fixture f;
      Session other(f.runtime, 16 << 20);
      other.RegisterCatalog("store", f.store);
      Session& writes = same_session ? f.session : other;
      Cells seen;
      f.store->on_call = [&](const std::string& call, const CancelToken&) {
        if (call == where) seen.push_back(Values(*f.session.Execute("SELECT count(*) FROM store.s.log").table, 0).at(0));
      };
      f.store->on_read = [&](const BindContext&) {
        writes.Execute("INSERT INTO store.s.log VALUES (1); INSERT INTO store.s.log VALUES (2)");
        // The column of the other table takes no null.
        Fails([&] { writes.Execute("INSERT INTO store.s.t VALUES (NULL, 1)"); });
      };
      const auto result = f.session.Execute("SELECT v.one + count(l.n) FROM store.s.view AS v LEFT JOIN store.s.log AS l ON true GROUP BY v.one");
      CHECK(Values(*result.table, 0) == Cells{1});  // The statement around all this keeps its own.
      const Cells expected = where == "abandon" || where == "rollback" ? Cells{2} : Cells{0, 1};
      if (seen != expected || f.Column(0, "log").size() != 2) throw std::runtime_error(where + (same_session ? "" : ", another session"));
    }
  }
}

// While the host takes rows, their query keeps its memory, so another one could wait for it for ever.
void NoQueryWhileItTakesRows() {
  Fixture f;
  f.session.Execute("CREATE TABLE mine AS SELECT 1 AS id, 2 AS v");
  const std::vector<std::function<void()>> refused{
      [&] { (void)f.session.Execute("SELECT * FROM mine"); }, [&] { (void)f.session.Sql("SELECT * FROM mine").Collect(); },
      [&] { (void)f.session.Sql("SELECT * FROM mine").Stream().Next(); }, [&] { f.session.Execute("INSERT INTO mine VALUES (3, 4)"); },
      [&] { f.session.Execute("INSERT INTO store.s.log VALUES (1)"); }, [&] { f.session.Close(); }};
  for (const auto& run : refused) {
    f.store->on_call = [&](const std::string& call, const CancelToken&) { if (call.starts_with("insert")) run(); };
    CHECK(Has(Fails([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }, ErrorCode::Invalid), "TableWriter::Insert()"));
    CHECK(f.Empty() && f.Column(0, "log").empty());
  }
  // To plan one, to cancel, and a query of another runtime are fine.
  Fixture other;
  f.store->on_call = [&](const std::string& call, const CancelToken&) {
    if (!call.starts_with("insert")) return;
    (void)f.session.Sql("SELECT * FROM mine");
    CHECK(other.session.Execute("SELECT 1").table->num_rows() == 1);
  };
  CHECK(f.Run("INSERT INTO store.s.t VALUES (1, 2)") == 1);
  f.store->on_call = [&](const std::string& call, const CancelToken& cancel) {
    if (!call.starts_with("insert")) return;
    f.session.Cancel();
    CHECK(cancel.cancelled());
  };
  Fails([&] { f.Run("INSERT INTO store.s.t VALUES (1, 2)"); }, ErrorCode::Cancelled);
  CHECK(f.Column(0) == Cells{1});
}

// The application takes the catalog from the session while a statement writes to it.
void TheCatalogStaysUntilTheEnd() {
  for (const std::string where : {"target s.t", "open 0 1", "insert 1", "commit"}) {
    Fixture f;
    const std::weak_ptr<Store> store = f.store;
    f.store->on_call = [&](const std::string& call, const CancelToken&) {
      if (call == where) {
        f.session.UnregisterCatalog("store");
        f.store.reset();
      }
      CHECK(!store.expired());
    };
    CHECK(f.Run("INSERT INTO store.s.t VALUES (1, 2)") == 1);
    CHECK(store.expired());
  }
}

// Each allocation of the calling thread fails once. The rows are there if and only if the statement says so.
void WithoutMemory() {
  Fixture f;
  const std::string sql = "INSERT INTO store.s.t (v, id) SELECT count(*), 1 FROM store.s.t";
  int failed = 0;
  for (int allocation = 0;; ++allocation) {
    const auto before = f.Column(0).size();
    const int failures = FailedNewCount();
    bool inserted = false;
    FailOneNewAfter(allocation);
    try { inserted = f.session.Execute(sql).rows_affected == 1; }
    catch (const std::exception&) {}
    FailNewAfter(-1);
    CHECK(f.Column(0).size() == before + inserted);
    const auto calls = f.store->TakeCalls();
    CHECK(inserted == (!calls.empty() && calls.back() == "commit" && f.Column(0).size() > before));
    if (FailedNewCount() == failures) {
      CHECK(inserted);
      break;
    }
    ++failed;
  }
  CHECK(failed > 100);
}

void MoreRowsThanMemory() {
  Fixture f(8 << 20);  // 2 MiB for a query, for 16 MiB of rows
  int64_t rows = 0;
  class Sum : public TableWriter {
   public:
    Sum(int64_t& rows, const Runtime& runtime) : rows_(rows), runtime_(runtime) {}
    // The query keeps its memory while it gives rows, and no longer. Its end can come while the last ones are here.
    void Insert(const Batch& rows) override {
      CHECK(rows_ || runtime_.stats().active_reserved_bytes > 0);
      rows_ += rows.num_rows();
    }
    void Finish() override { CHECK(runtime_.stats().active_reserved_bytes == 0); }
    void Abandon() noexcept override {}

   private:
    int64_t& rows_;
    const Runtime& runtime_;
  };
  f.store->instead = std::make_shared<Sum>(rows, *f.runtime);
  CHECK(f.Run("INSERT INTO store.s.t SELECT i, i + 1 FROM generate_series(1, 1000000) AS g(i)") == 1000000);
  CHECK(rows == 1000000);
  CHECK(f.runtime->stats().held_bytes == 0);
}

// What a writer keeps counts as held by the application. It does not stop the statement, but another query needs room.
void BatchesThatAWriterKeeps() {
  constexpr int64_t kRows = 1'000'000, kBytes = 2 * 8 * kRows;
  Fixture f(8 << 20);
  class Keeps : public TableWriter {
   public:
    void Insert(const Batch& rows) override { kept.push_back(rows); }
    void Finish() override {}
    void Abandon() noexcept override {}
    std::vector<Batch> kept;
  };
  const auto writer = std::make_shared<Keeps>();
  f.store->instead = writer;
  std::optional<ErrorCode> refused;
  f.store->on_call = [&](const std::string& call, const CancelToken&) {
    if (call != "commit") return;
    try { f.session.Execute("SELECT 1"); }
    catch (const EngineError& error) { refused = error.code(); }
  };
  CHECK(f.Run("INSERT INTO store.s.t SELECT i, i + 1 FROM generate_series(1, " + std::to_string(kRows) + ") AS g(i)") == kRows);
  const auto stats = f.runtime->stats();
  CHECK(stats.held_bytes >= kBytes && stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(refused == ErrorCode::ResourceLimit);
  // Half of them give their memory back, and then all.
  writer->kept.erase(writer->kept.begin() + writer->kept.size() / 2, writer->kept.end());
  CHECK(f.runtime->stats().held_bytes < stats.held_bytes);
  writer->kept.clear();
  CHECK(f.runtime->stats().held_bytes == 0);
  CHECK(f.session.Execute("SELECT 1").table->num_rows() == 1);
  // Small batches are mostly the descriptions of their columns. They count as those of a stream do.
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  f.session.RegisterTable("tiny", Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}));
  std::string rows = "SELECT x + 1 AS id, x AS v FROM tiny";
  for (int i = 0; i < 5; ++i) rows += " UNION ALL " + rows;
  std::vector<Batch> streamed;
  {
    auto stream = f.session.Sql(rows).Stream();
    while (const auto batch = stream.Next()) streamed.push_back(*batch);
  }
  const auto of_a_stream = f.runtime->stats().held_bytes;
  const auto batches = streamed.size();
  streamed.clear();
  CHECK(batches == 32 && f.runtime->stats().held_bytes == 0);
  f.store->on_call = [](const std::string&, const CancelToken&) {};
  CHECK(f.Run("INSERT INTO store.s.t " + rows) == 32);
  CHECK(writer->kept.size() == batches && f.runtime->stats().held_bytes >= of_a_stream);
  writer->kept.clear();
  CHECK(f.runtime->stats().held_bytes == 0);
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"rows", RowsArrive},
      {"columns", OnlyNamedColumns},
      {"names", Names},
      {"failures", AFailureLeavesNothing},
      {"incomplete targets", ATargetThatIsIncomplete},
      {"the first error", TheFirstErrorCounts},
      {"cancel", ACancelInEachCall},
      {"commit", ACommitDecides},
      {"one moment", ItReadsWhatWasThere},
      {"each run", EachRunIsAStatement},
      {"a transaction of the application", AnApplicationKeepsATransactionOpen},
      {"statements inside", StatementsInsideOfCalls},
      {"no query inside", NoQueryWhileItTakesRows},
      {"unregistered", TheCatalogStaysUntilTheEnd},
      {"failed allocations", WithoutMemory},
      {"more rows than memory", MoreRowsThanMemory},
      {"kept batches", BatchesThatAWriterKeeps},
      {"a moment of their own", CallsReadTheirOwnMoment},
      {"a time of its own", AnInsertInALookupHasItsOwnTime},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    broken = 0;
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
    if (broken) {
      std::cerr << name << ": broken rules\n";
      ++failed;
    }
  }
  return failed;
}
