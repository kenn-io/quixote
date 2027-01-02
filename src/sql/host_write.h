// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "active_statement.h"
#include "quixote/sql.h"
#include "sql/ast.h"

namespace quixote::sql {
// What a statement writes to a catalog of the host. As soon as the host has staged something or given a target, this
// sees to it that exactly one of CatalogTransaction::Commit() and Rollback() is called. It rolls back in the
// destructor, also if a statement is only planned.
class HostWrite {
 public:
  // `verb` is what the statement does, for errors, such as "INSERT into". `statement` has to live longer than this.
  HostWrite(const detail::ActiveStatement& statement, std::shared_ptr<Catalog> catalog,
            std::shared_ptr<CatalogTransaction> transaction, std::string verb, std::string catalog_name, std::string schema,
            std::string table, Position pos);
  ~HostWrite();
  HostWrite(const HostWrite&) = delete;
  HostWrite& operator=(const HostWrite&) = delete;

  // The name as it was written, with that of the catalog.
  const std::string& name() const noexcept { return shown_; }

  // Stages a new table, or that one goes away. False if there is one already, or none.
  bool Create(const CreateTableRequest& request);
  bool Drop();

  // Asks for the table that takes the rows. Only once, however often this is called.
  void Resolve(WriteKind kind);
  const Schema& schema() const noexcept { return target_->schema; }
  // For UPDATE and DELETE, see WriteTarget.
  const Query& rows() const noexcept { return *target_->rows; }
  bool whole_rows() const noexcept { return target_->whole_rows; }
  // The columns that a statement gives a value: those with one in `source_of`, which has an entry for each column of the
  // table. Fails if another one needs a value, too.
  std::vector<size_t> Filled(const std::vector<std::optional<size_t>>& source_of) const;

  // Runs `rows` and gives them to the host on this thread, then commits. Returns how many there were. `schema` is
  // theirs, and `columns` those for WriteRequest. From where `error_stands` is set, a cancel does not change
  // the error.
  int64_t Write(const Query& rows, const Schema& schema, std::vector<size_t> columns, ExecutionOptions options,
                const std::function<bool()>& cancelled, bool& error_stands);
  void Commit(const std::function<bool()>& cancelled, bool& error_stands);

 private:
  TableName Name() const noexcept { return {schema_, table_}; }
  [[noreturn]] void Unsupported() const;
  // Runs `stage`, a call that stages something and says so.
  bool Stage(const std::function<bool(const BindContext& context)>& stage);

  const detail::ActiveStatement& statement_;
  // Its transaction can refer to it, and the application can take it from the session meanwhile.
  const std::shared_ptr<Catalog> catalog_;
  const std::shared_ptr<CatalogTransaction> transaction_;
  const std::string verb_, schema_, table_, shown_;
  const Position pos_;
  std::optional<WriteTarget> target_;
  WriteKind kind_ = WriteKind::Insert;  // of target_
  std::shared_ptr<TableWriter> writer_;  // until its Finish() or Abandon()
  bool staged_ = false;                  // there is something for Commit() or Rollback()
  bool ended_ = false;                   // one of them was called
};
}  // namespace quixote::sql
