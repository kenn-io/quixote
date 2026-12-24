// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <string>
#include <vector>

#include "quixote/table_function.h"

namespace quixote::detail {
// A function that the host offers for FROM (Session::RegisterTableFunction).
struct HostTableFunction {
  std::string name;
  TableFunction function;
};

struct TableFunctionCallData {
  std::vector<std::string> names;  // of the parameters
  std::vector<Value> arguments;
};

struct TableFunctionAccess {
  // Calls the host.
  static Query Bind(const BindContext& context, const TableFunction& function, std::vector<Value> arguments);
};
}  // namespace quixote::detail
