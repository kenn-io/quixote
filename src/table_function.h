// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "quixote/table_function.h"

namespace quixote::detail {
// A function that the host offers for FROM (Session::RegisterTableFunction).
struct HostTableFunction {
  std::string name;
  TableFunction function;
  std::vector<std::string> parameter_types;
};

// The arguments of a call, one for each parameter. Nothing stands for one that the call left out, and
// that is not the same as NULL.
using TableFunctionArguments = std::vector<std::optional<Value>>;

struct TableFunctionCallData {
  std::vector<std::string> names;  // of the parameters
  std::vector<Value> arguments;
  std::vector<bool> given;
};

struct TableFunctionAccess {
  // Calls the host.
  static Query Bind(const BindContext& context, const TableFunction& function, const TableFunctionArguments& arguments);
};
}  // namespace quixote::detail
