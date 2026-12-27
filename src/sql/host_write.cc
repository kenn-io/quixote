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

void TableWriter::Update(const Batch&) {
  throw EngineError(ErrorCode::NotImplemented, "the writer of the table does not override TableWriter::Update()");
}

void TableWriter::Delete(const Batch&) {
  throw EngineError(ErrorCode::NotImplemented, "the writer of the table does not override TableWriter::Delete()");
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

bool CatalogTransaction::CreateTable(const BindContext&, const TableName&, const CreateTableRequest&) { throw NotOverridden(); }

bool CatalogTransaction::DropTable(const BindContext&, const TableName&) { throw NotOverridden(); }

void CatalogTransaction::Commit(const CancelToken&) {
  throw EngineError(ErrorCode::NotImplemented, "the catalog does not override CatalogTransaction::Commit()");
}

void CatalogTransaction::Rollback() noexcept {}

namespace sql {
HostWrite::HostWrite(const detail::ActiveStatement& statement, std::shared_ptr<Catalog> catalog,
                     std::shared_ptr<CatalogTransaction> transaction, std::string verb, std::string catalog_name, std::string schema,
                     std::string table, Position pos)
    : statement_(statement), catalog_(std::move(catalog)), transaction_(std::move(transaction)), verb_(std::move(verb)),
      schema_(std::move(schema)), table_(std::move(table)), shown_(std::move(catalog_name) + "." + schema_ + "." + table_), pos_(pos) {
  if (!transaction_) Fail(pos_, "cannot " + verb_ + " " + shown_ + ": its catalog is read-only");
}

bool HostWrite::Stage(const std::function<bool(const BindContext& context)>& stage) {
  bool staged = false, supported = true;
  try {
    (void)statement_.AskHost([&](const BindContext& context) {
      // Kept in here, because a cancel meanwhile throws when this has returned.
      staged = stage(context);
      staged_ |= staged;
      return true;
    });
  } catch (const NotOverridden&) {
    supported = false;
  }
  if (!supported) Unsupported();
  return staged;
}

bool HostWrite::Create(const CreateTableRequest& request) {
  return Stage([&](const BindContext& context) { return transaction_->CreateTable(context, Name(), request); });
}

bool HostWrite::Drop() {
  return Stage([&](const BindContext& context) { return transaction_->DropTable(context, Name()); });
}

void HostWrite::Resolve(WriteKind kind) {
  if (target_) return;
  Stage([&](const BindContext& context) {
    target_ = transaction_->ResolveWriteTarget(context, Name(), kind);
    return target_.has_value();
  });
  kind_ = kind;
  if (!target_) Fail(pos_, staged_ ? "the catalog does not find the table that it has just created: " + shown_ : "table does not exist: " + shown_);
  if (!target_->open) Fail(pos_, "the host has returned a target without a function to open it for " + shown_);
  const auto count = target_->schema.fields.size();
  for (const auto column : target_->columns_with_default)
    if (column >= count)
      Fail(pos_, "columns_with_default of " + shown_ + " has the number " + std::to_string(column) + ", but the table has " +
                     std::to_string(count) + (count == 1 ? " column" : " columns"));
  if (kind == WriteKind::Insert) return;
  if (!target_->rows) Unsupported();
  if (!detail::QueryAccess::BelongsTo(statement_.session(), *target_->rows))
    Fail(pos_, "the rows of " + shown_ + " do not belong to this session");
  const Schema rows = target_->rows->schema();
  const auto same = [](const Field& a, const Field& b) { return a.name == b.name && a.type == b.type; };
  if (rows.fields.size() < count || !std::equal(target_->schema.fields.begin(), target_->schema.fields.end(), rows.fields.begin(), same))
    Fail(pos_, "the rows of " + shown_ + " have to begin with the columns of its schema");
  if (rows.fields.size() == count) Fail(pos_, "the rows of " + shown_ + " have no column that says which row it is");
}

void HostWrite::Unsupported() const {
  Fail(pos_, "cannot " + verb_ + " " + shown_ + ": its catalog does not support this", ErrorCode::NotImplemented);
}

HostWrite::~HostWrite() {
  if (writer_) detail::ActiveStatement::OnItsOwn([&] { writer_->Abandon(); });
  writer_.reset();
  if (staged_ && !ended_) detail::ActiveStatement::OnItsOwn([&] { transaction_->Rollback(); });
}

std::vector<size_t> HostWrite::Filled(const std::vector<std::optional<size_t>>& source_of) const {
  std::vector<size_t> filled;
  for (size_t i = 0; i < source_of.size(); ++i) {
    const auto& field = schema().fields[i];
    if (source_of[i]) filled.push_back(i);
    // Only the host knows what it puts into the other columns.
    else if (!field.nullable && std::ranges::find(target_->columns_with_default, i) == target_->columns_with_default.end())
      Fail(pos_, verb_ + " " + shown_ + " has to name the column " + field.name + ": it is NOT NULL and has no default");
  }
  return filled;
}

int64_t HostWrite::Write(const Query& rows, const Schema& schema, std::vector<size_t> columns, ExecutionOptions options,
                         const std::function<bool()>& cancelled, bool& error_stands) {
  using namespace detail;
  const auto check_cancelled = [&] { if (cancelled()) ThrowCancelled(); };
  check_cancelled();
  RuntimeAccess::CheckExternal(RuntimeAccess::Bind(statement_.session()));
  // Tells the host that nobody waits for its rows any more: the statement was cancelled, or its query has failed. Nobody
  // looks at the query while this thread is in a call of the host.
  const CancelSource stop(statement_.token());
  const auto tell = [stop = stop]() mutable {
    CancelledTokens to_tell;
    stop.Cancel(to_tell);
    to_tell.Tell();
  };
  const auto with_statement = statement_.token().OnCancel(tell);
  error_stands = true;  // From here on, each error says itself whether the statement was cancelled before.
  (void)statement_.AskHost([&](const BindContext&) {
    writer_ = target_->open({std::move(columns), stop.token()});
    return true;
  });
  if (!writer_) throw EngineError(ErrorCode::Invalid, "the host has returned no writer for " + shown_);

  const auto give = kind_ == WriteKind::Insert   ? &TableWriter::Insert
                    : kind_ == WriteKind::Update ? &TableWriter::Update
                                                 : &TableWriter::Delete;
  uint64_t count = 0;
  std::exception_ptr refused;  // what the host has thrown
  try {
    // Somebody can have closed the session, which also cancels the statement.
    auto stream = WithCleanup([&] { return QueryAccess::StartStream(rows, options, tell); }, check_cancelled);
    const auto on_cancel = statement_.token().OnCancel(QueryAccess::CancelHandle(stream));
    check_cancelled();
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
    while (const auto batch = stream.Next()) {
      if (!batch->num_rows()) continue;
      const Batch checked = WithSchema(budget, *batch, schema);
      try {
        (void)statement_.AskHost([&](const BindContext&) {
          RuntimeAccess::GiveRows(statement_.session(), [&] { ((*writer_).*give)(checked); });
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
    throw EngineError(e.code(), verb_ + " " + shown_ + ": " + e.what());
  }
  if (refused) std::rethrow_exception(std::move(refused));

  (void)statement_.AskHost([&](const BindContext&) {
    std::exchange(writer_, nullptr)->Finish();
    return true;
  });
  Commit(cancelled, error_stands);
  return static_cast<int64_t>(count);
}

void HostWrite::Commit(const std::function<bool()>& cancelled, bool& error_stands) {
  if (cancelled()) detail::ThrowCancelled();
  // The host decides from here on, also about a cancel.
  error_stands = ended_ = true;
  detail::ActiveStatement::OnItsOwn([&] { transaction_->Commit(statement_.token()); });
}
}  // namespace sql
}  // namespace quixote
