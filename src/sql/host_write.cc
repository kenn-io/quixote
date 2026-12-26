// SPDX-License-Identifier: MIT
#include "sql/host_write.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <typeinfo>
#include <utility>

#include "active_statement.h"
#include "batch.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime.h"

namespace quixote {
void TableWriter::Insert(const Batch&) {
  throw EngineError(ErrorCode::NotImplemented, "the writer of the table does not override TableWriter::Insert()");
}

namespace {
// Says that a catalog does not override a function. HostWrite knows the name of the table as it was written.
struct NotOverridden : EngineError {
  NotOverridden() : EngineError(ErrorCode::NotImplemented, "the catalog does not support this statement") {}
};
}  // namespace

std::optional<WriteTarget> CatalogTransaction::ResolveWriteTarget(const BindContext&, const TableName&, WriteKind) {
  throw NotOverridden();
}

void CatalogTransaction::Commit(const CancelToken&) {
  throw EngineError(ErrorCode::NotImplemented, "the catalog does not override CatalogTransaction::Commit()");
}

void CatalogTransaction::Rollback() noexcept {}

namespace sql {
HostWrite::HostWrite(std::shared_ptr<Catalog> catalog, std::shared_ptr<CatalogTransaction> transaction, std::string name)
    : catalog_(std::move(catalog)), transaction_(std::move(transaction)), name_(std::move(name)) {}

std::unique_ptr<HostWrite> HostWrite::To(const detail::ActiveStatement& statement, std::shared_ptr<Catalog> catalog,
                                         std::shared_ptr<CatalogTransaction> transaction, const InsertAst& ins, std::string shown) {
  std::unique_ptr<HostWrite> write(new HostWrite(std::move(catalog), std::move(transaction), std::move(shown)));
  const auto& name = write->name_;
  if (!write->transaction_) Fail(ins.pos, "cannot INSERT into " + name + ": its catalog is read-only");
  bool supported = true;
  try {
    (void)statement.AskHost([&](const BindContext& context) {
      // Kept in here, because a cancel meanwhile throws when this has returned.
      write->target_ = write->transaction_->ResolveWriteTarget(context, {ins.schema, ins.name}, WriteKind::Insert);
      return true;
    });
  } catch (const NotOverridden&) {
    supported = false;
  }
  if (!supported) Fail(ins.pos, "cannot INSERT into " + name + ": its catalog does not support this", ErrorCode::NotImplemented);
  if (!write->target_) Fail(ins.pos, "table does not exist: " + name);
  if (!write->target_->open) Fail(ins.pos, "the host has returned a target without a function to open it for " + name);
  const auto count = write->schema().fields.size();
  for (const auto column : write->target_->columns_with_default)
    if (column >= count)
      Fail(ins.pos, "columns_with_default of " + name + " has the number " + std::to_string(column) + ", but the table has " +
                        std::to_string(count) + (count == 1 ? " column" : " columns"));
  return write;
}

HostWrite::~HostWrite() {
  if (writer_) detail::ActiveStatement::OnItsOwn([&] { writer_->Abandon(); });
  writer_.reset();
  if (target_ && !ended_) detail::ActiveStatement::OnItsOwn([&] { transaction_->Rollback(); });
}

bool HostWrite::HasDefault(size_t column) const noexcept {
  return std::ranges::find(target_->columns_with_default, column) != target_->columns_with_default.end();
}

int64_t HostWrite::Insert(const detail::ActiveStatement& statement, const Query& rows, const Schema& schema, std::vector<size_t> columns,
                          ExecutionOptions options, const std::function<bool()>& cancelled, bool& error_stands) {
  using namespace detail;
  const auto check_cancelled = [&] { if (cancelled()) ThrowCancelled(); };
  check_cancelled();
  RuntimeAccess::CheckExternal(RuntimeAccess::Bind(statement.session()));
  // Tells the host that nobody waits for its rows any more: the statement was cancelled, or its query has failed. Nobody
  // looks at the query while this thread is in a call of the host.
  const CancelSource stop(statement.token());
  const auto tell = [stop = stop]() mutable {
    CancelledTokens to_tell;
    stop.Cancel(to_tell);
    to_tell.Tell();
  };
  const auto with_statement = statement.token().OnCancel(tell);
  error_stands = true;  // From here on, each error says itself whether the statement was cancelled before.
  (void)statement.AskHost([&](const BindContext&) {
    writer_ = target_->open({std::move(columns), stop.token()});
    return true;
  });
  if (!writer_) throw EngineError(ErrorCode::Invalid, "the host has returned no writer for " + name_);

  uint64_t count = 0;
  std::exception_ptr refused;  // what the host has thrown
  try {
    // Somebody can have closed the session, which also cancels the statement.
    auto stream = WithCleanup([&] { return QueryAccess::StartStream(rows, options, tell); }, check_cancelled);
    const auto on_cancel = statement.token().OnCancel(QueryAccess::CancelHandle(stream));
    check_cancelled();
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
    while (const auto batch = stream.Next()) {
      if (!batch->num_rows()) continue;
      const Batch checked = WithSchema(budget, *batch, schema);
      try {
        (void)statement.AskHost([&](const BindContext&) {
          RuntimeAccess::GiveRows(statement.session(), [&] { writer_->Insert(checked); });
          return true;
        });
      } catch (...) {
        refused = std::current_exception();
        if (!refused) throw;  // see WithCleanup
        break;
      }
      count += batch->num_rows();
    }
    // The error of the query comes first if it has failed before the host did. It cannot fail any more if this was
    // its last batch.
    if (refused) QueryAccess::End(stream);
  } catch (const EngineError& e) {
    if (e.code() == ErrorCode::Cancelled || typeid(e) != typeid(EngineError)) throw;  // One of the host stays as it is.
    throw EngineError(e.code(), "INSERT into " + name_ + ": " + e.what());
  }
  if (refused) std::rethrow_exception(std::move(refused));

  (void)statement.AskHost([&](const BindContext&) {
    std::exchange(writer_, nullptr)->Finish();
    return true;
  });
  check_cancelled();
  // The host decides from here on, also about a cancel.
  ended_ = true;
  ActiveStatement::OnItsOwn([&] { transaction_->Commit(statement.token()); });
  return static_cast<int64_t>(count);
}
}  // namespace sql
}  // namespace quixote
