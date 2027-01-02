// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "quixote/batch.h"
#include "quixote/bind_context.h"
#include "quixote/export.h"
#include "quixote/query.h"
#include "quixote/value.h"

namespace quixote {
namespace detail {
struct TableFunctionCallData;
struct TableFunctionAccess;
}

// EXPERIMENTAL: everything in this file can still change.
struct TableFunctionParameter {
  // Letters, digits and underscores, and not a digit first. No two parameters of a function have
  // names that differ only in ASCII case. SQL can give an argument by position or as `name => value`.
  std::string name;
  Type type;  // no list, struct or map
  // Whether a call can leave the argument out. Such parameters come after all others.
  bool optional = false;
};

// One call of a table function in a statement. It can be copied, and a copy can outlive the call.
class QUIXOTE_EXPORT TableFunctionCall {
 public:
  // One value for each parameter, in order and of its type. Each can be NULL, and one that the call
  // left out is. They live as long as this call or a copy of it.
  std::span<const Value> arguments() const noexcept;
  // The argument for the parameter of this name, in any ASCII case. Fails if there is no such parameter.
  const Value& operator[](std::string_view parameter) const;
  // Whether the call has an argument for this parameter, also if that is NULL. It can be false only for
  // an optional one. Fails if there is no such parameter.
  bool given(std::string_view parameter) const;

 private:
  friend struct detail::TableFunctionAccess;
  explicit TableFunctionCall(std::shared_ptr<const detail::TableFunctionCallData> data) : data_(std::move(data)) {}
  std::shared_ptr<const detail::TableFunctionCallData> data_;
};

// A function that SQL calls in FROM, see Session::RegisterTableFunction.
struct TableFunction {
  std::vector<TableFunctionParameter> parameters;
  // Returns the rows of a call as a query of the session, for example from FromSource(schema, open).
  // Its columns can depend on the arguments. The token of the context is for this call only and not for
  // reading the rows; the source hears of a cancel through ScanRequest::cancel or
  // BatchSource::RequestCancel().
  std::function<Query(const BindContext&, const TableFunctionCall&)> bind;
  FunctionMetadata metadata{};
};
}  // namespace quixote
