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
// What a statement writes to a table of a host's catalog. As soon as the host has given the target, this sees to it
// that exactly one of CatalogTransaction::Commit() and Rollback() is called. It rolls back in the destructor, also
// if a statement is only planned.
class HostWrite {
 public:
  // Asks for the table that `ins` names. `shown` is that name for errors.
  static std::unique_ptr<HostWrite> To(const detail::ActiveStatement& statement, std::shared_ptr<Catalog> catalog,
                                       std::shared_ptr<CatalogTransaction> transaction, const InsertAst& ins, std::string shown);
  ~HostWrite();
  HostWrite(const HostWrite&) = delete;
  HostWrite& operator=(const HostWrite&) = delete;

  const std::string& name() const noexcept { return name_; }
  const Schema& schema() const noexcept { return target_->schema; }
  bool HasDefault(size_t column) const noexcept;

  // Runs `rows` and gives them to the host on this thread, then commits. Returns how many there were. `schema` is
  // theirs and stands for `columns` of the table. From where `error_stands` is set, a cancel does not change the error.
  int64_t Insert(const detail::ActiveStatement& statement, const Query& rows, const Schema& schema, std::vector<size_t> columns,
                 ExecutionOptions options, const std::function<bool()>& cancelled, bool& error_stands);

 private:
  HostWrite(std::shared_ptr<Catalog> catalog, std::shared_ptr<CatalogTransaction> transaction, std::string name);

  // Its transaction can refer to it, and the application can take it from the session meanwhile.
  const std::shared_ptr<Catalog> catalog_;
  const std::shared_ptr<CatalogTransaction> transaction_;
  const std::string name_;
  std::optional<WriteTarget> target_;
  std::shared_ptr<TableWriter> writer_;  // until its Finish() or Abandon()
  bool ended_ = false;                   // Commit() or Rollback() was called
};
}  // namespace quixote::sql
